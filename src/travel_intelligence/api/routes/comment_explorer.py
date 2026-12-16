"""Additive endpoints for the comment exploration workbench."""

from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/social/comment-explorer", tags=["social"])
Key = Annotated[str, Query(pattern=r"^sha256:[0-9a-f]{64}$")]
Topic = Literal[
    "all", "cost", "transport", "food", "stay", "experience", "unclassified"
]


def service(request: Request):
    current = getattr(request.app.state, "comment_explorer", None)
    if current is None:
        raise HTTPException(503, "Dữ liệu khám phá bình luận chưa sẵn sàng")
    return current


@router.get("")
def explore(
    request: Request,
    group_a: Key,
    group_b: Key | None = None,
    metric: Literal["comments", "share", "videos"] = "share",
    topic: Topic = "all",
    min_comments: Annotated[int, Query(ge=1, le=13241)] = 1,
    limit: Annotated[int, Query(ge=1, le=50)] = 30,
    q: Annotated[str, Query(max_length=100)] = "",
):
    if group_a == group_b:
        raise HTTPException(422, "Chọn hai nhóm khác nhau để so sánh")
    try:
        return service(request).explore(
            [group_a] + ([group_b] if group_b else []),
            metric,
            topic,
            min_comments,
            limit,
            q,
        )
    except GoldReadinessError as exc:
        raise HTTPException(503, "Không đọc được dữ liệu bình luận") from exc


@router.get("/videos")
def videos(
    request: Request,
    group_id: Key,
    term_sk: Key,
    limit: Annotated[int, Query(ge=1, le=20)] = 10,
):
    try:
        return service(request).videos(group_id, term_sk, limit)
    except GoldReadinessError as exc:
        raise HTTPException(503, "Không đọc được phân bố video") from exc
