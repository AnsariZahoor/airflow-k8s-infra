"""
ETL pipeline: Extract user events from an API, transform into analytics
aggregates, and load into a data warehouse.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

USERS_API = "https://jsonplaceholder.typicode.com/users"
POSTS_API = "https://jsonplaceholder.typicode.com/posts"
COMMENTS_API = "https://jsonplaceholder.typicode.com/comments"


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "demo", "analytics"],
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    doc_md="""
    ## User Analytics ETL
    Pulls user, post, and comment data from a public API,
    computes per-user engagement metrics, and "loads" results.
    """,
)
def etl_user_analytics():

    @task()
    def extract_users() -> list[dict]:
        import requests

        resp = requests.get(USERS_API, timeout=30)
        resp.raise_for_status()
        users = resp.json()
        logger.info("Extracted %d users", len(users))
        return users

    @task()
    def extract_posts() -> list[dict]:
        import requests

        resp = requests.get(POSTS_API, timeout=30)
        resp.raise_for_status()
        posts = resp.json()
        logger.info("Extracted %d posts", len(posts))
        return posts

    @task()
    def extract_comments() -> list[dict]:
        import requests

        resp = requests.get(COMMENTS_API, timeout=30)
        resp.raise_for_status()
        comments = resp.json()
        logger.info("Extracted %d comments", len(comments))
        return comments

    @task()
    def transform(
        users: list[dict],
        posts: list[dict],
        comments: list[dict],
    ) -> list[dict]:
        posts_by_user: dict[int, list[dict]] = {}
        for p in posts:
            posts_by_user.setdefault(p["userId"], []).append(p)

        comments_by_post: dict[int, int] = {}
        for c in comments:
            comments_by_post[c["postId"]] = comments_by_post.get(c["postId"], 0) + 1

        analytics = []
        for user in users:
            uid = user["id"]
            user_posts = posts_by_user.get(uid, [])
            total_comments = sum(
                comments_by_post.get(p["id"], 0) for p in user_posts
            )
            avg_title_len = (
                sum(len(p["title"]) for p in user_posts) / len(user_posts)
                if user_posts
                else 0
            )
            analytics.append(
                {
                    "user_id": uid,
                    "username": user["username"],
                    "email": user["email"],
                    "post_count": len(user_posts),
                    "total_comments_received": total_comments,
                    "avg_title_length": round(avg_title_len, 2),
                    "engagement_score": round(
                        len(user_posts) * 0.4 + total_comments * 0.6, 2
                    ),
                }
            )

        analytics.sort(key=lambda x: x["engagement_score"], reverse=True)
        logger.info("Transformed analytics for %d users", len(analytics))
        return analytics

    @task()
    def load(analytics: list[dict]) -> None:
        logger.info("=== User Engagement Leaderboard ===")
        for rank, row in enumerate(analytics, 1):
            logger.info(
                "#%d  %s — posts: %d, comments: %d, score: %.2f",
                rank,
                row["username"],
                row["post_count"],
                row["total_comments_received"],
                row["engagement_score"],
            )
        logger.info(
            "Loaded %d records (demo — replace with DB/S3 sink)", len(analytics)
        )

    users = extract_users()
    posts = extract_posts()
    comments = extract_comments()
    result = transform(users, posts, comments)
    load(result)


etl_user_analytics()
