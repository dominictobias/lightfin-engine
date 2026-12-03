export type Counter = string | null;
type Checkpoint = { sequence: string; published_at_ms: number };
export type Voter = {
  id: string;
  health: string;
  term: Counter;
  committed_through: Counter;
};
export type Projection = {
  name: string;
  cursor: Counter;
  lag: Counter;
  replay_floor: Counter;
  expiry: string;
  reported_at_ms: number | null;
};
export type Sample = {
  sampled_at_ms: number;
  term: Counter;
  leader_id: Counter;
  committed_through: Counter;
  checkpoint: Checkpoint | null;
  voters: Voter[];
  projections: Projection[];
};
export type Status = { sample: Sample; sample_age_ms: number; stale_after_ms: number };
