package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path"
	"sort"
	"strings"
)

type s3Object struct {
	Key  string `json:"Key"`
	Size int64  `json:"Size"`
}

type s3Listing struct {
	objects []s3Object
	byExt   map[string]extUsage
}

type extUsage struct {
	count int
	bytes int64
}

func (l s3Listing) totalBytes() int64 {
	var total int64
	for _, o := range l.objects {
		total += o.Size
	}
	return total
}

func (l s3Listing) hasExt(ext string) bool {
	u, ok := l.byExt[ext]
	return ok && u.count > 0
}

// listBucket lists every object of a bucket/prefix with `aws s3api list-objects-v2`, following
// continuation tokens.
func listBucket(ctx context.Context, endpoint, bucket, prefix string) (s3Listing, error) {
	out := s3Listing{byExt: map[string]extUsage{}}
	token := ""
	for {
		args := []string{"--endpoint-url", endpoint, "s3api", "list-objects-v2", "--bucket", bucket}
		if prefix != "" {
			args = append(args, "--prefix", prefix)
		}
		if token != "" {
			args = append(args, "--continuation-token", token)
		}
		args = append(args, "--output", "json")
		cmd := exec.CommandContext(ctx, "aws", args...)
		cmd.Env = append(os.Environ(),
			"AWS_ACCESS_KEY_ID=tmbadmin",
			"AWS_SECRET_ACCESS_KEY=tmbsecret123",
			"AWS_DEFAULT_REGION=us-east-1",
		)
		raw, err := cmd.Output()
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				return out, fmt.Errorf("aws s3api list-objects-v2 %s/%s: %s", bucket, prefix, ee.Stderr)
			}
			return out, err
		}
		var page struct {
			Contents  []s3Object `json:"Contents"`
			IsTrunc   bool       `json:"IsTruncated"`
			NextToken string     `json:"NextContinuationToken"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			return out, err
		}
		for _, o := range page.Contents {
			out.objects = append(out.objects, o)
			ext := strings.ToLower(path.Ext(o.Key))
			if ext == "" {
				ext = "(none)"
			}
			u := out.byExt[ext]
			u.count++
			u.bytes += o.Size
			out.byExt[ext] = u
		}
		if !page.IsTrunc {
			break
		}
		token = page.NextToken
	}
	sort.Slice(out.objects, func(i, j int) bool { return out.objects[i].Key < out.objects[j].Key })
	return out, nil
}

// listingDigest is a cheap stability key for polling a running background compaction.
func (l s3Listing) digest() string {
	parts := make([]string, 0, len(l.objects))
	for _, o := range l.objects {
		parts = append(parts, fmt.Sprintf("%s:%d", o.Key, o.Size))
	}
	return strings.Join(parts, "|")
}

func (l s3Listing) breakdown() string {
	var parts []string
	exts := make([]string, 0, len(l.byExt))
	for ext := range l.byExt {
		exts = append(exts, ext)
	}
	sort.Strings(exts)
	for _, ext := range exts {
		u := l.byExt[ext]
		parts = append(parts, fmt.Sprintf("%s: %d obj / %s", ext, u.count, mib(u.bytes)))
	}
	return strings.Join(parts, ", ")
}
