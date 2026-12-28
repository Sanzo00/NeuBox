-- Task sharing mode for scheduler-level shared-card admission.
--
-- Existing rows and legacy submissions are exclusive.  Shared tasks are only
-- accepted with an effective hard execution timeout, and they are tracked as a
-- separate shared group in the scheduler so they never overlap exclusive work
-- on the same physical device.
ALTER TABLE tasks ADD COLUMN share_mode TEXT NOT NULL DEFAULT 'exclusive'
    CHECK (share_mode IN ('exclusive', 'shared'));
