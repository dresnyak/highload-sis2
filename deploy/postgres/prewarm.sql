-- Loads the working set into shared_buffers before a load test (make prewarm).
-- Run on the primary (indexes used by writes) and on the replica (heap + read indexes).
-- Why: the test machine keeps Docker's disk on a 5400 rpm HDD, ~70 ms per random page read,
-- while the whole request budget is 100 ms. Reading the files once sequentially is minutes;
-- reading them page by page under load would be hours.
CREATE EXTENSION IF NOT EXISTS pg_prewarm;
