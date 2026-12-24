package main

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus-community/parquet-common/convert"
	"github.com/prometheus-community/parquet-common/queryable"
	"github.com/prometheus-community/parquet-common/schema"
	pq_storage "github.com/prometheus-community/parquet-common/storage"
	"github.com/prometheus/common/promslog"
	prom_storage "github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/thanos-io/objstore"
)

// productionConvertOpts: honest production settings, NOT the 500-row unit-test defaults.
func productionConvertOpts(name string) []convert.ConvertOption {
	return []convert.ConvertOption{
		convert.WithName(name),
		convert.WithRowGroupSize(100_000),
		convert.WithColDuration(8 * time.Hour),
		// Same cardinality-ordered sort as the .tmb writer.
		convert.WithSortBy("__name__", "environment", "region", "zone", "service", "instance"),
		convert.WithBloomFilterLabels("__name__", "instance", "service", "environment"),
		convert.WithCompression(schema.WithCompressionCodec(schema.CompressionZstd)),
	}
}

// convertToParquet converts the TSDB block and uploads the shard's labels/chunks
// parquet files straight to the (raw, un-delayed) S3 bucket.
func convertToParquet(ctx context.Context, bkt objstore.Bucket, h convert.Convertible, mint, maxt int64, name string) error {
	shards, err := convert.ConvertTSDBBlock(ctx, bkt, mint, maxt, []convert.Convertible{h}, promslog.NewNopLogger(), productionConvertOpts(name)...)
	if err != nil {
		return fmt.Errorf("ConvertTSDBBlock: %w", err)
	}
	if shards != 1 {
		return fmt.Errorf("expected 1 shard, got %d", shards)
	}
	return nil
}

func parquetFileSizes(ctx context.Context, bkt objstore.Bucket, name string) (labels int64, chunks int64, err error) {
	lb, err := bkt.Attributes(ctx, schema.LabelsPfileNameForShard(name, 0))
	if err != nil {
		return 0, 0, fmt.Errorf("attributes labels: %w", err)
	}
	cb, err := bkt.Attributes(ctx, schema.ChunksPfileNameForShard(name, 0))
	if err != nil {
		return 0, 0, fmt.Errorf("attributes chunks: %w", err)
	}
	return lb.Size, cb.Size, nil
}

// openShard opens the converted shard (eagerly reading both parquet footers) over bucket.
func openShard(ctx context.Context, bucket objstore.Bucket, name string) (*pq_storage.ParquetShardOpener, error) {
	bucketOpener := pq_storage.NewParquetBucketOpener(bucket)
	shard, err := pq_storage.NewParquetShardOpener(ctx, name, bucketOpener, bucketOpener, 0)
	if err != nil {
		return nil, fmt.Errorf("NewParquetShardOpener: %w", err)
	}
	return shard, nil
}

func newQueryable(shard *pq_storage.ParquetShardOpener) (prom_storage.Queryable, error) {
	shardsFinder := func(_ context.Context, _, _ int64) ([]pq_storage.ParquetShard, error) {
		return []pq_storage.ParquetShard{shard}, nil
	}
	chunksDecoder := schema.NewPrometheusParquetChunksDecoder(chunkenc.NewPool())
	return queryable.NewParquetQueryable(shardsFinder, nil, chunksDecoder)
}

// parquetDigest runs one case with full digest computation — verification passes ONLY.
func parquetDigest(ctx context.Context, q prom_storage.Querier, mint, maxt int64, c Case) (Digest, error) {
	ss := q.Select(ctx, true, &prom_storage.SelectHints{Start: mint, End: maxt}, c.Matchers...)
	return digestSeriesSet(ss)
}

// parquetConsume runs one case with the exact upstream BenchmarkSelect iteration loop —
// timed loops ONLY: no string formatting, no hashing.
func parquetConsume(ctx context.Context, q prom_storage.Querier, mint, maxt int64, c Case) error {
	ss := q.Select(ctx, true, &prom_storage.SelectHints{Start: mint, End: maxt}, c.Matchers...)
	return consumeSeriesSet(ss)
}
