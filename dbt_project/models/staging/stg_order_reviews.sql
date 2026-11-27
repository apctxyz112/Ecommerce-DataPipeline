SELECT
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    TRY_CAST(review_creation_date AS TIMESTAMP) AS review_creation_date,
    TRY_CAST(review_answer_timestamp AS TIMESTAMP) AS review_answer_timestamp,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    _batch_id
FROM {{ source('raw_silver', 'order_reviews') }}
