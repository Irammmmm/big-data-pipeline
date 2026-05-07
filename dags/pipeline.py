"""
Books Analytics Pipeline — Apache Airflow DAG
==============================================
Con Docker Compose, este archivo va en la carpeta dags/:
  Estructura:
    PIPELINE/
      docker-compose.yml
      Dockerfile
      dags/
        pipeline.py    <-- aqui
      dashboard.py
"""
from __future__ import annotations

import json
import os
import time
from collections import Counter
from datetime import datetime, timedelta

import pymongo
import requests
from airflow.decorators import dag, task
from bs4 import BeautifulSoup
from confluent_kafka import Consumer, KafkaError, Producer

# ── Configuration ──────────────────────────────────────────────────────────────
# En Docker usa: KAFKA_BOOTSTRAP=kafka:9092  MONGO_URI=mongodb://mongodb:27017
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "books_pipeline")
DATA_DIR = os.path.join(os.path.expanduser("~"), "pipeline_data")
os.makedirs(DATA_DIR, exist_ok=True)

RATING_MAP = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}


def _save(filename: str, data) -> str:
    path = os.path.join(DATA_DIR, filename)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    return path


def _load(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# ── DAG ────────────────────────────────────────────────────────────────────────
@dag(
    dag_id="books_pipeline",
    description="ETL pipeline: Open Library + Books to Scrape -> Kafka -> MongoDB -> Streamlit",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["books", "etl", "kafka", "mongodb"],
)
def books_pipeline():

    # ── Task 1: Extract from Open Library API ─────────────────────────────────
    @task()
    def extraer_openlibrary_api() -> str:
        subjects = ["programming", "python", "data_science", "machine_learning"]
        books = []

        for subject in subjects:
            url = f"https://openlibrary.org/subjects/{subject}.json?limit=30"
            try:
                resp = requests.get(url, timeout=30)
                resp.raise_for_status()
                for work in resp.json().get("works", []):
                    books.append({
                        "title": work.get("title", "Unknown"),
                        "authors": [a.get("name", "Unknown") for a in work.get("authors", [])],
                        "year": work.get("first_publish_year"),
                        "subjects": work.get("subject", [])[:5],
                        "category": subject.replace("_", " ").title(),
                        "source": "openlibrary",
                    })
            except Exception as exc:
                print(f"[OpenLibrary] Error fetching '{subject}': {exc}")

        print(f"[OpenLibrary] Extracted {len(books)} books")
        return _save("books_api.json", books)

    # ── Task 2: Scrape Books to Scrape ────────────────────────────────────────
    @task()
    def scraping_books_to_scrape() -> str:
        BASE = "https://books.toscrape.com/"
        books = []

        try:
            resp = requests.get(BASE, timeout=30)
            soup = BeautifulSoup(resp.text, "html.parser")
            categories = [
                (a.text.strip(), BASE + a["href"])
                for a in soup.select("ul.nav-list ul li a")
            ][:10]
        except Exception as exc:
            print(f"[Scraping] Error fetching categories: {exc}")
            categories = []

        for cat_name, cat_url in categories:
            url = cat_url
            while url:
                try:
                    resp = requests.get(url, timeout=30)
                    soup = BeautifulSoup(resp.text, "html.parser")

                    for article in soup.select("article.product_pod"):
                        title_el = article.select_one("h3 > a")
                        price_el = article.select_one("p.price_color")
                        rating_el = article.select_one("p.star-rating")
                        avail_el = article.select_one("p.availability")

                        price_str = price_el.text.strip() if price_el else "0.00"
                        price = float(
                            "".join(c for c in price_str if c.isdigit() or c == ".")
                        )
                        rating_word = rating_el["class"][1] if rating_el else "One"

                        books.append({
                            "title": title_el["title"] if title_el else "Unknown",
                            "price": price,
                            "rating": RATING_MAP.get(rating_word, 1),
                            "availability": avail_el.text.strip() if avail_el else "Unknown",
                            "category": cat_name,
                            "source": "books_to_scrape",
                        })

                    next_btn = soup.select_one("li.next > a")
                    url = (cat_url.rsplit("/", 1)[0] + "/" + next_btn["href"]) if next_btn else None

                except Exception as exc:
                    print(f"[Scraping] Error on {url}: {exc}")
                    break

        print(f"[Scraping] Extracted {len(books)} books from {len(categories)} categories")
        return _save("books_scraped.json", books)

    # ── Task 3: Publish to Kafka ───────────────────────────────────────────────
    @task()
    def enviar_books_kafka(api_path: str, scraped_path: str) -> dict:
        books_api = _load(api_path)
        books_scraped = _load(scraped_path)

        producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

        def _on_delivery(err, msg):
            if err:
                print(f"[Kafka] Delivery error: {err}")

        for book in books_api:
            producer.produce(
                "books_api",
                value=json.dumps(book, ensure_ascii=False).encode(),
                callback=_on_delivery,
            )

        for book in books_scraped:
            producer.produce(
                "books_scraping",
                value=json.dumps(book, ensure_ascii=False).encode(),
                callback=_on_delivery,
            )

        remaining = producer.flush(timeout=30)
        if remaining:
            print(f"[Kafka] Warning: {remaining} messages not delivered")

        print(f"[Kafka] Sent {len(books_api)} API + {len(books_scraped)} scraped books")
        return {"api_count": len(books_api), "scraped_count": len(books_scraped)}

    # ── Task 4: Consume from Kafka and Transform ───────────────────────────────
    @task()
    def consumo_transformacion_books(counts: dict) -> str:
        conf = {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"books_consumer_{int(time.time())}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
        consumer = Consumer(conf)
        consumer.subscribe(["books_api", "books_scraping"])

        api_books: list = []
        scraped_books: list = []
        total = counts["api_count"] + counts["scraped_count"]
        consumed = 0
        empty_polls = 0

        while consumed < total and empty_polls < 10:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise Exception(f"Kafka error: {msg.error()}")
                continue

            empty_polls = 0
            book = json.loads(msg.value().decode())

            if msg.topic() == "books_api":
                book["authors_str"] = ", ".join(book.get("authors", []))
                api_books.append(book)
            else:
                book["price_range"] = (
                    "economico" if book["price"] < 20
                    else "estandar" if book["price"] < 40
                    else "premium"
                )
                scraped_books.append(book)

            consumed += 1

        consumer.close()
        print(f"[Kafka Consumer] Consumed and transformed {consumed}/{total} messages")
        return _save("books_transformed.json", {"books_api": api_books, "books_scraped": scraped_books})

    # ── Task 5: Load to MongoDB ────────────────────────────────────────────────
    @task()
    def cargar_books_mongodb(transformed_path: str) -> str:
        data = _load(transformed_path)
        client = pymongo.MongoClient(MONGO_URI)
        db = client[MONGO_DB]

        db.books_api.drop()
        db.books_scraped.drop()

        if data["books_api"]:
            db.books_api.insert_many(data["books_api"])
        if data["books_scraped"]:
            db.books_scraped.insert_many(data["books_scraped"])

        api_n = len(data["books_api"])
        scraped_n = len(data["books_scraped"])
        client.close()
        print(f"[MongoDB] Loaded {api_n} API books and {scraped_n} scraped books")
        return "mongodb_loaded"

    # ── Task 6: Calculate Metrics ──────────────────────────────────────────────
    @task()
    def calcular_metricas_books(signal: str) -> str:
        client = pymongo.MongoClient(MONGO_URI)
        db = client[MONGO_DB]

        scraped = list(db.books_scraped.find({}, {"_id": 0}))
        api_count = db.books_api.count_documents({})

        if not scraped:
            client.close()
            print("[Metrics] No scraped data found")
            return "no_data"

        prices = [b["price"] for b in scraped]
        ratings = [b["rating"] for b in scraped]
        sorted_prices = sorted(prices)

        metrics = {
            "total_books_scraped": len(scraped),
            "total_books_api": api_count,
            "price_stats": {
                "min": round(min(prices), 2),
                "max": round(max(prices), 2),
                "avg": round(sum(prices) / len(prices), 2),
                "median": round(sorted_prices[len(sorted_prices) // 2], 2),
            },
            "rating_distribution": {str(k): v for k, v in Counter(ratings).items()},
            "books_by_category": dict(Counter(b.get("category", "Unknown") for b in scraped)),
            "price_range_distribution": dict(Counter(b.get("price_range", "N/A") for b in scraped)),
            "top_10_expensive": sorted(scraped, key=lambda x: x["price"], reverse=True)[:10],
            "top_10_rated": sorted(scraped, key=lambda x: x["rating"], reverse=True)[:10],
            "generated_at": datetime.now().isoformat(),
        }

        db.books_metricas.drop()
        db.books_metricas.insert_one(metrics)
        client.close()
        print(f"[Metrics] Calculated metrics for {len(scraped)} books")
        return "metrics_done"

    # ── Task 7: Signal Dashboard ───────────────────────────────────────────────
    @task()
    def actualizar_dashboard_streamlit(signal: str) -> str:
        flag = os.path.join(DATA_DIR, "dashboard_ready.json")
        with open(flag, "w") as f:
            json.dump({"last_updated": datetime.now().isoformat(), "status": "ready"}, f)
        print(f"[Dashboard] Pipeline complete — flag written to {flag}")
        return flag

    # ── DAG wiring ─────────────────────────────────────────────────────────────
    #
    #  extraer_openlibrary_api ──┐
    #                            ├──> enviar_books_kafka
    #  scraping_books_to_scrape ─┘          |
    #                                       v
    #                           consumo_transformacion_books
    #                                       |
    #                                       v
    #                            cargar_books_mongodb
    #                                       |
    #                                       v
    #                           calcular_metricas_books
    #                                       |
    #                                       v
    #                       actualizar_dashboard_streamlit

    api_path = extraer_openlibrary_api()
    scraped_path = scraping_books_to_scrape()
    counts = enviar_books_kafka(api_path, scraped_path)
    transformed_path = consumo_transformacion_books(counts)
    loaded = cargar_books_mongodb(transformed_path)
    metrics_done = calcular_metricas_books(loaded)
    actualizar_dashboard_streamlit(metrics_done)


books_pipeline()
