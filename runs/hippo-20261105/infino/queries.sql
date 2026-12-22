-- Infino: the 92 queries in Infino SQL (DataFusion), same Q01-Q92 tags and result order as
-- clickhouse/queries.sql and duckdb-parquet/queries.sql.
-- Plain SQL: each query says what the bench asks, with no prefilter or rewrite standing in for
-- an engine path. Body is full-text indexed (analyzer `split_by_non_alpha`, with positions), so
-- its tokens are the bench's: maximal ASCII alphanumeric runs, lowercased.
-- Terms, AND/OR, phrases and negation are text_match(Body, query [, mode]); a quoted query is a
-- phrase, and `"a b"~N` a phrase with slop N (Lucene's). Prefix, suffix and the c.che wildcard are regexp_like(lower(Body), …) with the bench's
-- token boundaries; infix is ILIKE '%x%'. Fuzzy is the per-token levenshtein over
-- unnest(string_to_array(…)) of the lowercased, separator-collapsed Body.
-- Top-k (Q33-Q53) is bm25_search / bm25_search_prefix, k = 100; a WHERE on the function ranks
-- within the rows the predicate keeps (the top 100 among them, not a filtered global top 100).
-- Fuzzy top-k is a fuzzy term, `word~N`, ranked as Lucene's fuzzy query ranks it.

-- Q01 task=count filter=term freq=hi
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'error');
-- Q02 task=count filter=term freq=lo
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'payment');
-- Q03 task=count filter=and freq=hi (AND, 2 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'failed order', 'and');
-- Q04 task=count filter=and freq=hi (AND, 4 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'failed charge card cache', 'and');
-- Q05 task=count filter=and freq=lo (AND, 8 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'failed send order confirmation email service expected post', 'and');
-- Q06 task=count filter=or freq=hi (OR, 2 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'error failed');
-- Q07 task=count filter=or freq=hi (OR, 4 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'connection request conversion post');
-- Q08 task=count filter=or freq=mid (OR, 8 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'payment exception refused send confirmation email expected deadline');
-- Q09 task=count filter=or,minmatch freq=hi (>=2 of 4)
SELECT count(*) FROM otel_logs WHERE (text_match(Body, 'error failed', 'and') OR text_match(Body, 'error charge', 'and') OR text_match(Body, 'error cache', 'and') OR text_match(Body, 'failed charge', 'and') OR text_match(Body, 'failed cache', 'and') OR text_match(Body, 'charge cache', 'and'));
-- Q10 task=count filter=phrase freq=mid (phrase, 2 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"place order"');
-- Q11 task=count filter=phrase freq=mid (phrase, 4 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"failed to place order"');
-- Q12 task=count filter=phrase freq=lo (phrase, 8 tokens)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"post to email service expected 200 got 500"');
-- Q13 task=count filter=phrase,proximity freq=hi (failed within 2 of order)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"failed order"~2');
-- Q14 task=count filter=phrase,or freq=hi (phrase OR term)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"failed to place order" charge');
-- Q15 task=count filter=phrase,and freq=mid (phrase AND term)
SELECT count(*) FROM otel_logs WHERE text_match(Body, '"failed to place order" charge', 'and');
-- Q16 task=count filter=regexp freq=hi (charg.*)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])charg');
-- Q17 task=count filter=regexp freq=hi (ord.*)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])ord');
-- Q18 task=count filter=regexp freq=mid (conn.*)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])conn');
-- Q19 task=count filter=regexp freq=hi (single-char wildcard mid: c.che -> cache)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])c[a-z0-9]che([^a-z0-9]|$)');
-- Q20 task=count filter=prefix freq=mid (conn)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])conn');
-- Q21 task=count filter=prefix freq=hi (charg)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])charg');
-- Q22 task=count filter=fuzzy freq=mid (levenshtein distance 1)
SELECT count(DISTINCT rid) FROM (SELECT _id AS rid, unnest(string_to_array(regexp_replace(lower(body), '[^a-z0-9]+', ' ', 'g'), ' ')) AS tok FROM otel_logs) WHERE tok <> '' AND levenshtein(tok, 'connection') <= 1;
-- Q23 task=count filter=fuzzy freq=mid (levenshtein distance 2)
SELECT count(DISTINCT rid) FROM (SELECT _id AS rid, unnest(string_to_array(regexp_replace(lower(body), '[^a-z0-9]+', ' ', 'g'), ' ')) AS tok FROM otel_logs) WHERE tok <> '' AND levenshtein(tok, 'connection') <= 2;
-- Q24 task=count filter=fuzzy,prefix freq=mid (levenshtein-2 AND prefix, same 'conn' root)
SELECT count(DISTINCT rid) FROM (SELECT _id AS rid, body, unnest(string_to_array(regexp_replace(lower(body), '[^a-z0-9]+', ' ', 'g'), ' ')) AS tok FROM otel_logs) WHERE regexp_like(lower(body), '(^|[^a-z0-9])conn') AND tok <> '' AND levenshtein(tok, 'connection') <= 2;
-- Q25 task=count filter=like freq=mid (prefix wildcard conn%)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])conn');
-- Q26 task=count filter=like freq=hi (suffix wildcard %tion)
SELECT count(*) FROM otel_logs WHERE regexp_like(lower(Body), 'tion([^a-z0-9]|$)');
-- Q27 task=count filter=like freq=mid (middle wildcard %nnec%)
SELECT count(*) FROM otel_logs WHERE Body ILIKE '%nnec%';
-- Q28 task=count filter=and,negation freq=hi (error but NOT cache)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'error') AND NOT text_match(Body, 'cache');
-- Q29 task=count filter=or,negation freq=hi (error/failed, excluding charge)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'error failed') AND NOT text_match(Body, 'charge');
-- Q30 task=count filter=term,window freq=hi (term + Timestamp BETWEEN 6h)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'error') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00';
-- Q31 task=count filter=and,window freq=hi (term + service + Timestamp BETWEEN 6h)
SELECT count(*) FROM otel_logs WHERE ServiceName = 'frontend' AND text_match(Body, 'failed') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00';
-- Q32 task=count filter=or,window freq=mid (8-token OR within a BETWEEN 6h window)
SELECT count(*) FROM otel_logs WHERE text_match(Body, 'payment exception refused send confirmation email expected deadline') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00';
-- Q33 task=top_k filter=term freq=hi
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'charge', 100) ORDER BY score DESC LIMIT 100;
-- Q34 task=top_k filter=term freq=mid
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'connection', 100) ORDER BY score DESC LIMIT 100;
-- Q35 task=top_k filter=term freq=lo
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'payment', 100) ORDER BY score DESC LIMIT 100;
-- Q36 task=top_k filter=and freq=hi (AND, 2 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'failed order', 100, 'and') ORDER BY score DESC LIMIT 100;
-- Q37 task=top_k filter=and freq=hi (AND, 4 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'failed charge card cache', 100, 'and') ORDER BY score DESC LIMIT 100;
-- Q38 task=top_k filter=and freq=lo (AND, 8 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'failed send order confirmation email service expected post', 100, 'and') ORDER BY score DESC LIMIT 100;
-- Q39 task=top_k filter=or freq=hi (OR, 2 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'error failed', 100) ORDER BY score DESC LIMIT 100;
-- Q40 task=top_k filter=or freq=hi (OR, 4 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'connection request conversion post', 100) ORDER BY score DESC LIMIT 100;
-- Q41 task=top_k filter=or freq=mid (OR, 8 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'payment exception refused send confirmation email expected deadline', 100) ORDER BY score DESC LIMIT 100;
-- Q42 task=top_k filter=or,minmatch freq=hi (>=2 of 4)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'error failed charge cache', 100) WHERE (text_match(Body, 'error failed', 'and') OR text_match(Body, 'error charge', 'and') OR text_match(Body, 'error cache', 'and') OR text_match(Body, 'failed charge', 'and') OR text_match(Body, 'failed cache', 'and') OR text_match(Body, 'charge cache', 'and')) ORDER BY score DESC LIMIT 100;
-- Q43 task=top_k filter=phrase freq=mid (phrase, 2 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', '"place order"', 100) ORDER BY score DESC LIMIT 100;
-- Q44 task=top_k filter=phrase freq=mid (phrase, 4 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', '"failed to place order"', 100) ORDER BY score DESC LIMIT 100;
-- Q45 task=top_k filter=phrase freq=lo (phrase, 8 tokens)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', '"post to email service expected 200 got 500"', 100) ORDER BY score DESC LIMIT 100;
-- Q46 task=top_k filter=regexp freq=mid (conn.*)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search_prefix('otel_logs', 'body', 'conn', 100) ORDER BY score DESC LIMIT 100;
-- Q47 task=top_k filter=prefix freq=hi (charg)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search_prefix('otel_logs', 'body', 'charg', 100) ORDER BY score DESC LIMIT 100;
-- Q48 task=top_k filter=fuzzy freq=mid (levenshtein distance 1)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'connection~1', 100) ORDER BY score DESC LIMIT 100;
-- Q49 task=top_k filter=fuzzy freq=mid (levenshtein distance 2)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'connection~2', 100) ORDER BY score DESC LIMIT 100;
-- Q50 task=top_k filter=like freq=mid (prefix wildcard conn%)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search_prefix('otel_logs', 'body', 'conn', 100) ORDER BY score DESC LIMIT 100;
-- Q51 task=top_k filter=phrase,or freq=hi (phrase OR term)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', '"failed to place order" charge', 100) ORDER BY score DESC LIMIT 100;
-- Q52 task=top_k filter=and,negation freq=hi (error but NOT cache)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'error', 100) WHERE NOT text_match(Body, 'cache') ORDER BY score DESC LIMIT 100;
-- Q53 task=top_k filter=and,window freq=hi (term + service + Timestamp BETWEEN 6h)
SELECT Timestamp, ServiceName, Body, score FROM bm25_search('otel_logs', 'body', 'charge', 100) WHERE ServiceName = 'payment' AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' ORDER BY score DESC LIMIT 100;
-- Q54 task=group_by filter=or freq=hi (key=SeverityText, ordered)
SELECT SeverityText, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error failed') GROUP BY SeverityText ORDER BY cnt DESC;
-- Q55 task=group_by filter=term freq=hi (key=SeverityText, ordered)
SELECT SeverityText, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'charge') GROUP BY SeverityText ORDER BY cnt DESC;
-- Q56 task=group_by filter=and freq=hi (key=SeverityText, NO order by)
SELECT SeverityText, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'failed order', 'and') GROUP BY SeverityText;
-- Q57 task=group_by filter=or freq=hi (key=ScopeName, top 20 ordered)
SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error failed') GROUP BY ScopeName ORDER BY cnt DESC LIMIT 20;
-- Q58 task=group_by filter=regexp freq=hi (key=ScopeName)
SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])charg') GROUP BY ScopeName ORDER BY cnt DESC LIMIT 20;
-- Q59 task=group_by filter=fuzzy freq=mid (key=ScopeName)
SELECT scopename, count(DISTINCT rid) AS cnt FROM (SELECT _id AS rid, scopename, unnest(string_to_array(regexp_replace(lower(body), '[^a-z0-9]+', ' ', 'g'), ' ')) AS tok FROM otel_logs) WHERE tok <> '' AND levenshtein(tok, 'connection') <= 1 GROUP BY scopename ORDER BY cnt DESC LIMIT 20;
-- Q60 task=group_by filter=or freq=hi (key=ScopeName, NO order by)
SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error failed') GROUP BY ScopeName;
-- Q61 task=group_by filter=term freq=hi (key=minute)
SELECT date_trunc('minute', Timestamp) AS minute, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error') GROUP BY minute ORDER BY minute;
-- Q62 task=group_by filter=and freq=hi (key=minute)
SELECT date_trunc('minute', Timestamp) AS minute, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'failed order', 'and') GROUP BY minute ORDER BY minute;
-- Q63 task=group_by filter=phrase freq=mid (key=minute)
SELECT date_trunc('minute', Timestamp) AS minute, count(*) AS cnt FROM otel_logs WHERE text_match(Body, '"failed to place order"') GROUP BY minute ORDER BY minute;
-- Q64 task=group_by filter=or freq=hi (key=minute)
SELECT date_trunc('minute', Timestamp) AS minute, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error failed charge') GROUP BY minute ORDER BY minute;
-- Q65 task=group_by filter=term freq=hi (key=minute, NO order by)
SELECT date_trunc('minute', Timestamp) AS minute, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error') GROUP BY minute;
-- Q66 task=group_by filter=and freq=hi (key=SeverityText, Body term + indexed service)
SELECT SeverityText, count(*) AS cnt FROM otel_logs WHERE ServiceName = 'frontend' AND text_match(Body, 'failed') GROUP BY SeverityText ORDER BY cnt DESC;
-- Q67 task=group_by filter=or freq=hi (two keys: SeverityText, ScopeName)
SELECT SeverityText, ScopeName, count(*) AS cnt FROM otel_logs WHERE text_match(Body, 'error failed') GROUP BY SeverityText, ScopeName ORDER BY cnt DESC LIMIT 20;
-- Q68 task=recent filter=and,window freq=hi (recent failed-order logs from checkout)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'checkout' AND text_match(Body, 'failed order', 'and') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q69 task=recent filter=or,window freq=hi (recent error/failed/charge, severity>=warn)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'error failed charge') AND SeverityNumber >= 13 AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q70 task=recent filter=term,window freq=hi (recent error logs in a 6h window)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'error') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q71 task=recent filter=phrase,window freq=mid (recent 'failed to place order')
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, '"failed to place order"') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q72 task=recent filter=and,window freq=hi (recent payment charges)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'payment' AND text_match(Body, 'charge') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q73 task=recent filter=window (pure time-series tail: recent cart logs, no text search)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'cart' AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q74 task=recent filter=regexp,window freq=hi (recent charg* logs in a 6h window)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])charg') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q75 task=recent filter=or,window freq=mid (recent connection/request/conversion logs)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'connection request conversion') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' ORDER BY Timestamp DESC LIMIT 100;
-- Q76 task=recent filter=and,window freq=hi (checkout failed&order, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'checkout' AND text_match(Body, 'failed order', 'and') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' LIMIT 100;
-- Q77 task=recent filter=or,window freq=hi (error/failed/charge sev>=warn, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'error failed charge') AND SeverityNumber >= 13 AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' LIMIT 100;
-- Q78 task=recent filter=term,window freq=hi (error 6h, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'error') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' LIMIT 100;
-- Q79 task=recent filter=phrase,window freq=mid (failed to place order 6h, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, '"failed to place order"') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' LIMIT 100;
-- Q80 task=recent filter=and,window freq=hi (payment charges, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'payment' AND text_match(Body, 'charge') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' LIMIT 100;
-- Q81 task=recent filter=window (cart tail, NO order by, no text search)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE ServiceName = 'cart' AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' LIMIT 100;
-- Q82 task=recent filter=regexp,window freq=hi (charg.* 6h, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE regexp_like(lower(Body), '(^|[^a-z0-9])charg') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' LIMIT 100;
-- Q83 task=recent filter=or,window freq=mid (connection/request/conversion, NO order by)
SELECT Timestamp, ServiceName, SeverityText, Body FROM otel_logs WHERE text_match(Body, 'connection request conversion') AND Timestamp BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 00:30:00' LIMIT 100;
-- Q84 task=join filter=term freq=hi (frontend 'failed' traces that also involve payment)
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND a.ServiceName = 'frontend' AND text_match(a.Body, 'failed') AND b.ServiceName = 'payment';
-- Q85 task=join filter=or freq=hi
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, 'error failed') AND b.ServiceName = 'payment';
-- Q86 task=join filter=phrase freq=mid
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, '"failed to place order"') AND b.ServiceName = 'payment';
-- Q87 task=join filter=regexp freq=hi
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND regexp_like(lower(a.Body), '(^|[^a-z0-9])charg') AND b.ServiceName = 'frontend';
-- Q88 task=join filter=and freq=hi (failed&order traces that also involve cart)
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, 'failed order', 'and') AND b.ServiceName = 'cart';
-- Q89 task=join filter=or freq=mid
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, 'connection request') AND b.ServiceName = 'frontend';
-- Q90 task=join filter=and freq=hi
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, 'charge request', 'and') AND b.ServiceName = 'frontend';
-- Q91 task=join filter=term freq=hi
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND text_match(a.Body, 'order') AND b.ServiceName = 'payment';
-- Q92 task=join filter=prefix freq=hi
SELECT count(DISTINCT a.TraceId) FROM otel_logs a JOIN otel_logs b ON a.TraceId = b.TraceId WHERE a.TraceId != '' AND regexp_like(lower(a.Body), '(^|[^a-z0-9])charg') AND b.ServiceName = 'frontend';
