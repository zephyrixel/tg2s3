-- Index the complete queue cursor so ties can stop at LIMIT without a sort.
DROP INDEX idx_gc_pending;
CREATE INDEX idx_gc_pending ON gc_queue(next_attempt, block_id) WHERE state = 'pending';
