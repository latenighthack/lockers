-- Parked work by kind and park time, for operators ageing dead letters.
CREATE INDEX work_parked_age ON work(kind, completed_at) WHERE state = 4;
