-- Links have no primary key (issue_id is NULL on space-level links), so the warehouse replicates
-- them keyed by request_id. Writes depend on it: dropping this index leaves the published table
-- without a replica identity, and Postgres then refuses its UPDATEs and DELETEs.
ALTER TABLE tracker.link REPLICA IDENTITY USING INDEX link_request_id_unique;
