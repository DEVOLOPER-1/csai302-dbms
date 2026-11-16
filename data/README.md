# Dataset and sample files

This directory holds the customer support dataset used as the demonstration workload for `dbcore` alongside static knowledge-base markdown articles.

## Subdirectories and files

- `samples/tickets.csv`: 3,000 customer support tickets across 1,099 distinct `customer_id` values (`ticket_id`, `created_at`, `channel`, `customer_id`, `language`, `subject`, `message`, `product`, `priority`). Channels: `email`, `webform`, `call_center`, `whatsapp`. Languages: `ar`, `en`. Products: `foundation`, `gift_box`, `lipstick`, `perfume`, `serum`, `shampoo`. Priorities: `low`, `normal`, `high`.
- `samples/tickets_labeled.csv`: 900 labeled ticket records matching a subset of `ticket_id` values in `tickets.csv` (`ticket_id`, `intent`, `sentiment`, `category`, `resolution_time_hours`, `is_escalated`). Categories: `account`, `billing`, `logistics`, `marketing`, `product`.
- `samples/kb_articles.jsonl`: 160 JSON-lines knowledge-base entries (`article_id`, `title`, `content`, `tags`) for object storage in M2 and exact top-k vector search in M5.
- `knowledge_base/`: Four markdown troubleshooting articles used to test directory KB loading and object storage.

CSV and JSONL files exist only as raw import inputs for `dbcore`. `dbcore` persists loaded records in custom binary page files under `.dbdata/`.
