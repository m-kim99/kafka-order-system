/**
 * Kafka protocol constants used by dev-kafka (test double for CI/dev).
 */

export const ApiKey = {
  Produce: 0,
  Fetch: 1,
  ListOffsets: 2,
  Metadata: 3,
  OffsetCommit: 8,
  OffsetFetch: 9,
  FindCoordinator: 10,
  JoinGroup: 11,
  Heartbeat: 12,
  LeaveGroup: 13,
  SyncGroup: 14,
  DescribeGroups: 15,
  ListGroups: 16,
  ApiVersions: 18,
  CreateTopics: 19,
  DeleteTopics: 20,
  InitProducerId: 22,
} as const;

export const API_NAMES: Record<number, string> = Object.fromEntries(
  Object.entries(ApiKey).map(([name, key]) => [key, name]),
);

/**
 * Versions advertised in ApiVersions. Deliberately low so that every request and
 * response uses the simple, non-flexible encodings. kafkajs picks
 * min(its best implemented version, our max).
 */
export const SUPPORTED_VERSIONS: Record<number, [min: number, max: number]> = {
  [ApiKey.Produce]: [3, 3],
  [ApiKey.Fetch]: [4, 4],
  [ApiKey.ListOffsets]: [1, 1],
  [ApiKey.Metadata]: [0, 1],
  [ApiKey.OffsetCommit]: [2, 2],
  [ApiKey.OffsetFetch]: [1, 1],
  [ApiKey.FindCoordinator]: [0, 0],
  [ApiKey.JoinGroup]: [0, 1],
  [ApiKey.Heartbeat]: [0, 0],
  [ApiKey.LeaveGroup]: [0, 0],
  [ApiKey.SyncGroup]: [0, 0],
  [ApiKey.DescribeGroups]: [0, 0],
  [ApiKey.ListGroups]: [0, 0],
  [ApiKey.ApiVersions]: [0, 2],
  [ApiKey.CreateTopics]: [0, 0],
  [ApiKey.DeleteTopics]: [0, 0],
  [ApiKey.InitProducerId]: [0, 0],
};

export const ErrorCode = {
  NONE: 0,
  OFFSET_OUT_OF_RANGE: 1,
  CORRUPT_MESSAGE: 2,
  UNKNOWN_TOPIC_OR_PARTITION: 3,
  COORDINATOR_NOT_AVAILABLE: 15,
  INVALID_TOPIC_EXCEPTION: 17,
  ILLEGAL_GENERATION: 22,
  INCONSISTENT_GROUP_PROTOCOL: 23,
  UNKNOWN_MEMBER_ID: 25,
  REBALANCE_IN_PROGRESS: 27,
  UNSUPPORTED_VERSION: 35,
  TOPIC_ALREADY_EXISTS: 36,
  INVALID_PARTITIONS: 37,
} as const;
