# Lab Docker PostgreSQL CDC → Apache Doris

Lab tái hiện ví dụ `student1` và `student2` trong bài VeloDB. Sau khi bạn chuẩn bị nguồn và tạo một `CREATE JOB … FROM POSTGRES … TO DATABASE`, Doris tự tạo hai bảng đích, đọc dữ liệu ban đầu rồi theo dõi PostgreSQL WAL. Chế độ tự tạo bảng trên Doris 4.1.5 đang ở trạng thái thử nghiệm và có ngữ nghĩa *at-least-once*. [Bài viết VeloDB](https://www.velodb.io/blog/postgresql-cdc-to-apache-doris-real-time-sync-with-one-sql-statement) · [Tài liệu Apache Doris](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/continuous-load-postgresql-database/)

## 1. Khởi động service

Chạy các lệnh từ thư mục chứa `compose.yaml` trên máy có Docker và Docker Compose v2. Hướng dẫn tải JAR bên dưới dùng Bash và các tiện ích GNU trên Linux. Dành khoảng 8 GiB RAM cho lab và 10 GiB đĩa trống nếu cần tải image từ đầu.

| Service | Image | Địa chỉ từ máy host | Địa chỉ trong mạng Docker |
| --- | --- | --- | --- |
| `postgres` | `postgres:16.10-alpine` | `127.0.0.1:15432` | `postgres:5432` |
| `doris-fe` | `apache/doris:all-in-one-4.1.5` | SQL `127.0.0.1:19030`, HTTP `127.0.0.1:18030` | SQL `doris-fe:9030` |
| `doris-be` | `apache/doris:all-in-one-4.1.5` | | Heartbeat `doris-be:9050` |

```bash
docker compose up -d --wait --wait-timeout 180
docker compose ps
```

Đợi cả ba service báo `healthy`. Các healthcheck kiểm tra tiến trình và kết nối nội bộ. Từ bước 2, bạn tự đăng ký BE, bật logical WAL, cài JAR, tạo publication, nạp dữ liệu và tạo job.

PostgreSQL khởi tạo với user `postgres`, database `postgres` và mật khẩu lab `postgres_lab`. Có thể đặt `POSTGRES_PASSWORD` qua `.env` trước lần khởi tạo volume đầu tiên. Có thể đổi cổng host qua `POSTGRES_PORT`, `DORIS_SQL_PORT` hoặc `DORIS_HTTP_PORT`. Nếu mạng `172.31.240.0/24` bị trùng, đặt `LAB_SUBNET_PREFIX` thành ba octet của một mạng `/24` còn trống trước lần khởi động đầu tiên. Giữ IP FE và BE ổn định khi dùng lại volume metadata Doris.

## 2. Đăng ký Doris BE

Tra IP của BE rồi mở MySQL client có sẵn trong FE.

```bash
docker compose exec doris-fe getent hosts doris-be
docker compose exec doris-fe mysql -h 127.0.0.1 -P 9030 -u root
```

Chạy tại dấu nhắc `mysql>`. Dùng IP từ lệnh `getent` nếu đã đổi subnet. Chỉ chạy `ALTER SYSTEM ADD BACKEND` khi `SHOW BACKENDS` chưa có BE tương ứng.

```sql
SHOW FRONTENDS;
SHOW BACKENDS;
ALTER SYSTEM ADD BACKEND "172.31.240.11:9050";
```

Chạy lại `SHOW BACKENDS;` sau vài giây. Tiếp tục khi BE có `Alive = true`. Có thể giữ cửa sổ `mysql>` để dùng ở bước 5.

## 3. Cài CDC Client và JDBC driver cho Doris

Image all-in-one chứa FE và BE nhưng lược bỏ CDC Client. Doris BE sẽ chạy `cdc-client.jar` khi job cần đọc nguồn. Lệnh dưới đây trích đúng JAR từ gói Apache Doris 4.1.5, đối chiếu SHA-512 của cả gói rồi chép JAR vào volume của BE. Gói x64 tải qua mạng khoảng 4,3 GB, còn đĩa cục bộ chỉ lưu JAR. [Nội dung image all-in-one](https://github.com/apache/doris/blob/master/docker/runtime/all-in-one/4.1/README.md#what-the-build-actually-removes) · [Bản phát hành Apache Doris](https://doris.apache.org/download/)

```bash
(
  set -euo pipefail
  doris_lab_tmp=$(mktemp -d)
  trap 'rm -rf -- "$doris_lab_tmp"' EXIT
  doris_lab_release=https://apache-doris-downloads.oss-accelerate.aliyuncs.com/apache-doris-4.1.5-bin-x64.tar.gz
  doris_lab_member=apache-doris-4.1.5-bin-x64/be/lib/cdc_client/cdc-client.jar

  curl -fsSL "$doris_lab_release.sha512" > "$doris_lab_tmp/release.sha512"
  read -r doris_lab_expected _ < "$doris_lab_tmp/release.sha512"
  doris_lab_actual=$(
    {
      curl -fL "$doris_lab_release" | tee /dev/fd/3 |
        tar -xzOi -f - "$doris_lab_member" > "$doris_lab_tmp/cdc-client.jar"
    } 3>&1 | sha512sum
  )
  if [[ ${doris_lab_actual%% *} != "$doris_lab_expected" ]]; then
    printf '%s\n' 'SHA-512 của gói Doris không khớp.' >&2
    exit 1
  fi
  test -s "$doris_lab_tmp/cdc-client.jar"
  docker compose cp "$doris_lab_tmp/cdc-client.jar" \
    doris-be:/opt/apache-doris/be/lib/cdc_client/cdc-client.jar
)
```

Tải PostgreSQL JDBC driver 42.7.15 và chép vào thư mục `jdbc_drivers` của FE. FE và BE dùng chung volume này. Trong `CREATE JOB`, Doris tìm driver theo tên file. [pgJDBC](https://jdbc.postgresql.org/download/) · [Cách Doris tìm JDBC driver](https://doris.apache.org/docs/4.x/lakehouse/catalogs/jdbc-catalog-overview/)

```bash
(
  set -euo pipefail
  doris_lab_tmp=$(mktemp -d)
  trap 'rm -rf -- "$doris_lab_tmp"' EXIT
  curl -fsSL -o "$doris_lab_tmp/postgresql-42.7.15.jar" \
    https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar
  test -s "$doris_lab_tmp/postgresql-42.7.15.jar"
  docker compose cp "$doris_lab_tmp/postgresql-42.7.15.jar" \
    doris-fe:/opt/apache-doris/fe/jdbc_drivers/postgresql-42.7.15.jar
)

docker compose exec doris-be ls -lh /opt/apache-doris/be/lib/cdc_client/cdc-client.jar
docker compose exec doris-fe ls -lh /opt/apache-doris/fe/jdbc_drivers/postgresql-42.7.15.jar
docker compose exec doris-be ls -lh /opt/apache-doris/be/jdbc_drivers/postgresql-42.7.15.jar
```

## 4. Cấu hình PostgreSQL

### Bật logical WAL

```bash
docker compose exec postgres psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres
```

Chạy tại dấu nhắc `psql`. `ALTER SYSTEM` lưu thiết lập trong volume dữ liệu. [PostgreSQL ALTER SYSTEM](https://www.postgresql.org/docs/16/sql-altersystem.html) · [Yêu cầu nguồn PostgreSQL của Doris](https://doris.apache.org/docs/dev/data-operate/import/import-way/streaming-job/prerequisites/generic-postgresql/)

```sql
SHOW wal_level;
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET max_replication_slots = 10;
ALTER SYSTEM SET max_wal_senders = 10;
\q
```

Khởi động lại PostgreSQL để áp dụng và kiểm tra giá trị thực tế.

```bash
docker compose restart postgres
docker compose up -d --wait --wait-timeout 60 postgres
docker compose exec postgres psql -X -U postgres -d postgres \
  -c 'SHOW wal_level' -c 'SHOW max_replication_slots' -c 'SHOW max_wal_senders'
```

Kết quả lần lượt là `logical`, `10` và `10`.

### Tạo bảng nguồn, dữ liệu mẫu và publication

Mở lại `psql` bằng lệnh ở trên và chạy khối SQL trên database `postgres`. Hai bảng có khóa chính để Doris có thể áp dụng các lần cập nhật và xóa. Role `doris_sync` dùng mật khẩu mẫu `cdc_lab_password`. Nếu đổi mật khẩu, dùng cùng giá trị trong `CREATE JOB` ở bước 5.

```sql
CREATE SCHEMA cdc_test;

CREATE TABLE cdc_test.student1 (
    id integer PRIMARY KEY,
    name varchar(80) NOT NULL,
    score integer NOT NULL
);

CREATE TABLE cdc_test.student2 (
    id integer PRIMARY KEY,
    name varchar(80) NOT NULL,
    score integer NOT NULL
);

INSERT INTO cdc_test.student1 (id, name, score) VALUES
    (1, 'An', 80), (2, 'Binh', 86);
INSERT INTO cdc_test.student2 (id, name, score) VALUES
    (10, 'Dung', 78), (11, 'Hanh', 91);

CREATE ROLE doris_sync WITH LOGIN REPLICATION PASSWORD 'cdc_lab_password';
GRANT CONNECT ON DATABASE postgres TO doris_sync;
GRANT USAGE ON SCHEMA cdc_test TO doris_sync;
GRANT SELECT ON cdc_test.student1, cdc_test.student2 TO doris_sync;

CREATE PUBLICATION dbz_publication FOR ALL TABLES;

SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'dbz_publication' AND schemaname = 'cdc_test'
ORDER BY tablename;
```

Kết quả gồm `student1` và `student2`. Publication theo bài viết được tạo bằng user quản trị. Tên publication sẽ được truyền rõ ràng cho Doris 4.1.5. Doris tự tạo replication slot của job khi bạn bỏ qua `slot_name`. [Cấu hình publication và replication slot](https://doris.apache.org/docs/dev/data-operate/import/import-way/streaming-job/prerequisites/generic-postgresql/#step-3-configure-the-publication)

Có thể kiểm tra quyền đăng nhập và đọc nguồn. Lệnh dùng TCP qua tên service Docker và `-W` sẽ hỏi mật khẩu của `doris_sync`.

```bash
docker compose exec postgres psql -X -h postgres -U doris_sync -d postgres -W \
  -c 'SELECT * FROM cdc_test.student1 ORDER BY id'
```

## 5. Tạo Doris streaming job

Trong client MySQL của FE, tạo database đích và chạy `CREATE JOB`. JDBC URL dùng `postgres:5432` vì FE và CDC Client truy cập PostgreSQL qua mạng Compose. `offset = initial` đọc dữ liệu mẫu trước rồi theo dõi WAL. Lab có một BE nên bảng đích dùng một replica. [Cú pháp CDC tự tạo bảng](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/continuous-load-postgresql-database/)

```sql
CREATE DATABASE IF NOT EXISTS target_test_db;
USE target_test_db;

CREATE JOB test_postgres_job
ON STREAMING
FROM POSTGRES (
    "jdbc_url" = "jdbc:postgresql://postgres:5432/postgres",
    "driver_url" = "postgresql-42.7.15.jar",
    "driver_class" = "org.postgresql.Driver",
    "user" = "doris_sync",
    "password" = "cdc_lab_password",
    "database" = "postgres",
    "schema" = "cdc_test",
    "include_tables" = "student1,student2",
    "publication_name" = "dbz_publication",
    "offset" = "initial"
)
TO DATABASE target_test_db (
    "table.create.properties.replication_num" = "1"
);
```

## 6. Kiểm tra snapshot và thay đổi từ WAL

Tại Doris, kiểm tra job và đợi đủ hai dòng dữ liệu gốc trong mỗi bảng. Khi job đã theo dõi WAL, `CurrentOffset` sẽ có `lsn`. Xem thêm `LoadStatistic`, `SucceedTaskCount`, `FailedTaskCount` và `JobRuntimeMsg`. Lúc nguồn không thay đổi, Doris có thể báo đang chờ dữ liệu. [Các trường trạng thái job](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/continuous-load-overview/#view-load-status)

```sql
SELECT * FROM jobs("type" = "insert") WHERE Name = 'test_postgres_job'\G
SHOW TABLES FROM target_test_db;
SELECT id, name, score FROM target_test_db.student1 ORDER BY id;
SELECT id, name, score FROM target_test_db.student2 ORDER BY id;
```

Ở PostgreSQL, chạy giao dịch sau khi đã thấy dữ liệu gốc ở Doris.

```sql
BEGIN;
UPDATE cdc_test.student1 SET score = 95 WHERE id = 1;
DELETE FROM cdc_test.student1 WHERE id = 2;
INSERT INTO cdc_test.student1 VALUES (3, 'Chi', 92);

UPDATE cdc_test.student2 SET score = 88 WHERE id = 10;
DELETE FROM cdc_test.student2 WHERE id = 11;
INSERT INTO cdc_test.student2 VALUES (12, 'Linh', 93);
COMMIT;
```

Chạy lại các truy vấn Doris ở đầu bước 6 sau khi job xử lý giao dịch. Đối chiếu các giá trị đã cập nhật, các ID mới và các ID đã bị xóa.

| Bảng | Dữ liệu gốc từ snapshot | Dữ liệu sau giao dịch PostgreSQL |
| --- | --- | --- |
| `student1` | `(1, An, 80)`, `(2, Binh, 86)` | `(1, An, 95)`, `(3, Chi, 92)` |
| `student2` | `(10, Dung, 78)`, `(11, Hanh, 91)` | `(10, Dung, 88)`, `(12, Linh, 93)` |

## 7. Kiểm tra thay đổi schema ở nguồn PostgreSQL

Thực hiện sau khi hoàn tất bước 6 và `test_postgres_job` đang đọc WAL. Job tự tạo bảng ở bước 5 đã bật đồng bộ `ADD COLUMN` và `DROP COLUMN`. Doris nhận schema mới từ sự kiện `Relation` khi xử lý DML tiếp theo trên chính bảng đó. Chạy từng lượt dưới đây và đợi Doris áp dụng thay đổi trước khi chuyển sang lượt kế tiếp. [Đồng bộ thay đổi schema PostgreSQL trong Doris 4.1](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/schema-change-postgresql/)

### Thêm cột và ghi dữ liệu mới

Trong `psql`, dùng user `postgres` để thêm cột `cohort` vào `cdc_test.student1`, sau đó chèn một dòng có giá trị cho cột mới.

```sql
ALTER TABLE cdc_test.student1
    ADD COLUMN cohort varchar(16) NOT NULL DEFAULT 'unassigned';

INSERT INTO cdc_test.student1 (id, name, score, cohort)
VALUES (4, 'Mai', 89, 'K2026');

SELECT id, cohort FROM cdc_test.student1 ORDER BY id;
```

Trong client MySQL của Doris, chạy `DESC` đến khi thấy `cohort`, rồi kiểm tra cả dòng cũ và dòng mới.

```sql
DESC target_test_db.student1;
SELECT id, cohort FROM target_test_db.student1 ORDER BY id;
```

| `id` | `cohort` trên PostgreSQL | `cohort` trên Doris |
| --- | --- | --- |
| 1 | `unassigned` | `NULL` |
| 3 | `unassigned` | `NULL` |
| 4 | `K2026` | `K2026` |

Doris thêm `cohort` dưới dạng cột nullable. `DEFAULT` và `NOT NULL` của nguồn không được sao chép. Các dòng đã có ở Doris trước khi thêm cột giữ `NULL` cho đến khi có thay đổi dữ liệu tương ứng. [Hành vi `ADD COLUMN`](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/schema-change-postgresql/#supported-schema-changes)

### Xóa cột và kiểm tra CDC tiếp tục đọc WAL

Sau khi Doris đã nhận đủ cột và dữ liệu ở lượt trên, dùng `psql` xóa cột `cohort` vừa tạo và cập nhật điểm của dòng mẫu.

```sql
ALTER TABLE cdc_test.student1 DROP COLUMN cohort;
UPDATE cdc_test.student1 SET score = 90 WHERE id = 4;
```

Trong Doris, chờ `DESC` hiển thị lại ba cột `id`, `name`, `score`, rồi kiểm tra điểm mới và trạng thái job.

```sql
DESC target_test_db.student1;
SELECT id, name, score FROM target_test_db.student1 WHERE id = 4;
SELECT * FROM jobs("type" = "insert") WHERE Name = 'test_postgres_job'\G
```

Dòng `id = 4` có kết quả `(4, Mai, 90)` và job tiếp tục xử lý WAL. Các thao tác đổi tên, đổi kiểu cột hoặc thay đổi ràng buộc trên cột hiện có cần được xử lý thủ công ở Doris. [Phạm vi đồng bộ thay đổi schema](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/schema-change-postgresql/#considerations)

## 8. Chẩn đoán và dừng lab

| Hiện tượng | Thao tác kiểm tra |
| --- | --- |
| `No backend available` hoặc lỗi replica | Chạy `SHOW BACKENDS;` và kiểm tra BE `Alive = true`. Kiểm tra `table.create.properties.replication_num` bằng `1` trong job. |
| Không kết nối được PostgreSQL | Từ shell máy host, chạy `docker compose exec doris-be bash -ec 'exec 3<>/dev/tcp/postgres/5432'` và thử tương tự với `doris-fe`. Kiểm tra quyền đọc bằng lệnh `psql` của bước 4. |
| Thiếu JDBC driver hoặc CDC Client | Chạy ba lệnh `ls` ở bước 3. Tên `driver_url` phải trùng tên JAR của pgJDBC. |
| Job lỗi hoặc bị `PAUSED` | Xem `ErrorMsg` và `JobRuntimeMsg` trong `jobs()`. Dùng `SELECT * FROM tasks("type" = "insert") WHERE JobId = '<ID từ jobs()>'\G` để xem lỗi từng task. |
| Replication slot giữ WAL | Trong `psql`, chạy `SELECT slot_name, active, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots WHERE database = 'postgres';`. So sánh với `CurrentOffset` của job. |

```bash
docker compose logs --tail 100 postgres doris-fe doris-be
# Log riêng của CDC Client sau khi BE đã thử khởi chạy client
docker compose exec doris-be tail -n 100 /opt/apache-doris/be/log/cdc-client.out
```

Trong Doris, có thể tạm dừng job, tiếp tục từ checkpoint sau khi xử lý lỗi, hoặc xóa job khi kết thúc bài thực hành. Chạy từng lệnh theo mục đích. [Các thao tác quản lý job](https://doris.apache.org/docs/4.x/data-operate/import/import-way/streaming-job/continuous-load-overview/#common-operations)

```sql
PAUSE JOB WHERE jobName = 'test_postgres_job';
RESUME JOB WHERE jobName = 'test_postgres_job';
DROP JOB WHERE jobName = 'test_postgres_job';
```

`docker compose down` dừng và gỡ container, đồng thời giữ các volume. Để làm lại từ đầu, `docker compose down -v` xóa toàn bộ dữ liệu, metadata và JAR của lab. Các bước 1–7 có thể thực hiện lại trên volume mới.
