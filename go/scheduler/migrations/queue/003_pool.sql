-- A pool is a set of queues with dispatchers and producers of their own, so a
-- method gets one queue per pool. Existing queues are the default pool's ('').
ALTER TABLE scheduler.queue ADD COLUMN pool TEXT NOT NULL DEFAULT '';
ALTER TABLE scheduler.queue
    DROP CONSTRAINT queue_method_unique,
    DROP CONSTRAINT queue_request_type_unique,
    ADD CONSTRAINT queue_pool_method_unique UNIQUE (pool, service, method),
    ADD CONSTRAINT queue_pool_request_type_unique UNIQUE (pool, request_type);
