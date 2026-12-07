-- A namespace is a set of queues with dispatchers and producers of their own,
-- so a method gets one queue per namespace. Existing queues are the default
-- namespace's ('').
ALTER TABLE scheduler.queue ADD COLUMN namespace TEXT NOT NULL DEFAULT '';
ALTER TABLE scheduler.queue
    DROP CONSTRAINT queue_method_unique,
    DROP CONSTRAINT queue_request_type_unique,
    ADD CONSTRAINT queue_namespace_method_unique UNIQUE (namespace, service, method),
    ADD CONSTRAINT queue_namespace_request_type_unique UNIQUE (namespace, request_type);
