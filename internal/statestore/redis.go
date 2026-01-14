package statestore

import (
	"context"
	"fmt"
	"time"

	"local-streaming/internal/common"

	"github.com/redis/go-redis/v9"
)

func writeRedisStreamState(ctx context.Context, rdb *redis.Client, streamID string, t common.StreamRequestType, eng common.Engine, ttl time.Duration) error {
	if rdb == nil {
		return nil
	}
	if streamID == "" {
		return fmt.Errorf("missing stream_id")
	}

	activeKey := fmt.Sprintf("stream:%s:active_engine", streamID)
	statusKey := fmt.Sprintf("stream:%s:status", streamID)

	switch t {
	case common.StreamRequestStart:
		engine := string(eng)
		if engine == "" {
			engine = string(common.EngineGStreamer)
		}
		pipe := rdb.Pipeline()
		pipe.Set(ctx, activeKey, engine, ttl)
		pipe.Set(ctx, statusKey, "running", ttl)
		pipe.Set(ctx, fmt.Sprintf("stream:%s:last_event_ts", streamID), time.Now().UTC().Format(time.RFC3339Nano), ttl)
		_, err := pipe.Exec(ctx)
		return err
	case common.StreamRequestStop:
		pipe := rdb.Pipeline()
		pipe.Set(ctx, statusKey, "stopped", ttl)
		pipe.Set(ctx, fmt.Sprintf("stream:%s:last_event_ts", streamID), time.Now().UTC().Format(time.RFC3339Nano), ttl)
		_, err := pipe.Exec(ctx)
		return err
	case common.StreamRequestSwitch:
		engine := string(eng)
		if engine == "" {
			return nil
		}
		pipe := rdb.Pipeline()
		pipe.Set(ctx, activeKey, engine, ttl)
		pipe.Set(ctx, fmt.Sprintf("stream:%s:last_event_ts", streamID), time.Now().UTC().Format(time.RFC3339Nano), ttl)
		_, err := pipe.Exec(ctx)
		return err
	default:
		return nil
	}
}
