-- Upgrade step 3/3: retention & cleanup indexes
-- Run once on existing MySQL installations after upgrade-phase13.sql.

CREATE INDEX history_created ON ripple_history (created);
CREATE INDEX events_stamp    ON ripple_events  (stamp);
