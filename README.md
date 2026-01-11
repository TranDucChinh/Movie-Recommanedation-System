## Movie Recommendation Lambda Stack (Kafka + Spark + HDFS + MongoDB + FastAPI)

Huong dan su dung nhanh cho he thong goi y phim theo kieu Lambda (speed layer + batch layer).

### Thu muc chinh
- `docker-compose.yml`: gom cac stack con (HDFS, Kafka, Spark, Mongo, Serving).
- `deployment/`: cac file compose con + bien moi truong HDFS/Spark.
- `spark_client/`: Spark client + Jupyter + cron chay batch ALS.
- `streaming_simulator/`: script day su kien gia lap len Kafka.
- `serving/`: FastAPI gop ket qua speed/batch, cung cap API.
- `data/`: noi dat file lich su parquet (ratings.parquet).

### Yeu cau
- Docker + Docker Compose v2.
- Python 3.9 tro len tren may host de chay simulator (khong bat buoc neu tu day du lieu khac vao Kafka).
- Cac port con mo: 9870 (HDFS UI), 8085/8086 (Spark master UI), 8888 (Jupyter), 9123 (Kafdrop), 8006 (API), 9091/9092 (Kafka external).

### Chuan bi du lieu
1) Tai file lich su tai: https://drive.google.com/file/d/1xO8Jouz4e1114_hnZt5NftywWCpLI7E3/view?usp=drive_link
2) Dat file parquet tai `./data/ratings.parquet` (ten file nay duoc script su dung mac dinh).
3) Dua file vao HDFS sau khi stack chay:
	```bash
	docker cp data/ratings.parquet namenode:/app/ratings.parquet
	docker cp init_hdfs.sh namenode:/tmp/init_hdfs.sh
	docker exec -it namenode bash /tmp/init_hdfs.sh
	```
	Script se tao thu muc `/movies_recommendation/history_data` tren HDFS va upload file parquet.

### Khoi dong nhanh
```bash
docker compose up -d --build
```

- Kafka topic `user_interactions` duoc tao boi service `kafka-init` tu dong.
- Spark client tu dong chay `run.sh` de submit cac job streaming (`jobs/streaming2hdfs.py`, `jobs/speedlayer.py`) va mo Jupyter tai port 8888.
- Batch layer (`batch_layer/batch_train.py`) duoc chay bang cron moi 1 phut (xem `spark_client/crontab.txt`).
- API FastAPI khoi dong tai http://localhost:8006 (docs tai `/docs`).

### Sua loi Kafka (neu can)
Neu Kafka bi exit va khong the khoi dong lai, chay:
```bash
./fix_kafka.sh
```

Script nay se:
1. Dung Kafka containers
2. Xoa volumes cu co metadata conflict
3. Khoi dong lai Kafka moi
4. Tao lai topic `user_interactions`

**Tu dong monitor Kafka** (optional):
```bash
# Them vao crontab de check moi 5 phut
*/5 * * * * /home/chinhtc574/bigdata2/monitor_kafka.sh
```

### Dong chay du lieu
1) Speed layer: Kafka -> Spark Streaming (`jobs/speedlayer.py`) tinh top phim moi 30s/30m va luu Mongo collection `top_movie_in_one_hours`.
2) Ingestion batch: Kafka -> Spark Streaming (`jobs/streaming2hdfs.py`) ghi parquet vao HDFS `/movies_recommendation/history_data`.
3) Batch training: cron goi Spark submit `batch_layer/batch_train.py`, huan luyen ALS tren du lieu HDFS va ghi Mongo collection `user_recommendations`.
4) API: FastAPI ket hop batch + speed + metadata phim (`movies.csv`) de tra ve goi y theo user va trending.

### Day su kien gia lap
Sau khi stack san sang, chay tren host (dung Python 3.9):
```bash
cd streaming_simulator
pip install -r ../spark_client/requirements.txt  # can kafka-python, pandas, etc.
python run.py
```
Script se gui ~50 ban ghi mau len topic `user_interactions` (sudung brokers map ngoai 9091/9092). Lap lai neu can luong du lieu lon hon.

### Truy cap cac cong cu
- HDFS UI: http://localhost:9870
- Spark master UI: http://localhost:8085 va http://localhost:8086
- Jupyter (spark-client): http://localhost:8888 (khong co token)
- Kafdrop: http://localhost:9123
- API: http://localhost:8006/docs

### Cleanup
Dung script don dep volume va container:
```bash
./rm_volumes.sh
```