SET NAMES utf8mb4;
CREATE DATABASE IF NOT EXISTS surl DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE surl;

CREATE TABLE IF NOT EXISTS `mapping` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `status` tinyint unsigned NOT NULL DEFAULT 0 COMMENT '0:Draft 1:Working 2:Disabled',
  `long_url` varchar(1024) NOT NULL DEFAULT '' COMMENT 'origin url without scheme normalization',
  `expire_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'expire time in ms, 0 means never expire',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'redirect count',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'fencing token for optimistic concurrency control',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_short_code` (`short_code`),
  KEY `idx_status_expire` (`status`, `expire_at`),
  KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='active url mapping';

CREATE TABLE IF NOT EXISTS `mapping_deleted` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'archive record id',
  `origin_id` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'origin row id in mapping table',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `status` tinyint unsigned NOT NULL DEFAULT 0 COMMENT '0:Draft 1:Working 2:Disabled 3:Deleted',
  `long_url` varchar(1024) NOT NULL DEFAULT '' COMMENT 'origin url',
  `expire_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'expire time in ms',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'redirect count before deletion',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last version in active table',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  `deleted_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'deletion time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_origin_id` (`origin_id`),
  KEY `idx_short_code_deleted_at` (`short_code`, `deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='deleted url mapping archive';

CREATE TABLE IF NOT EXISTS `surl_count` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `short_code` varchar(12) NOT NULL DEFAULT '' COMMENT 'base62 short code',
  `click_count` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'total click count',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'version for optimistic concurrency',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last update time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_short_code` (`short_code`),
  KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='click count per short code';

CREATE TABLE IF NOT EXISTS `surl_consumer_progress` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
  `consumer_group` varchar(128) NOT NULL DEFAULT '' COMMENT 'kafka consumer group',
  `topic` varchar(128) NOT NULL DEFAULT '' COMMENT 'kafka topic',
  `partition_id` int unsigned NOT NULL DEFAULT 0 COMMENT 'kafka partition id',
  `last_applied_offset` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'last applied kafka offset (inclusive)',
  `version` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'version for optimistic concurrency',
  `created_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  `updated_at` bigint unsigned NOT NULL DEFAULT 0 COMMENT 'creation time in ms',
  PRIMARY KEY (`id`),
  UNIQUE KEY `udx_group_topic_partition` (`consumer_group`, `topic`, `partition_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='consumer progress for idempotent apply';
