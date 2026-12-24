package prombench

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

// Purge deletes every object under the configured prefix, so a matrix cell leaves no S3 footprint.
func Purge(c TmbConfig) {
	cmd := exec.Command("aws", "--endpoint-url", c.Endpoint, "s3", "rm", "--recursive", "--quiet",
		fmt.Sprintf("s3://%s/%s", c.Bucket, c.Prefix))
	cmd.Env = append(cmd.Environ(),
		"AWS_ACCESS_KEY_ID="+c.AccessKey,
		"AWS_SECRET_ACCESS_KEY="+c.SecretKey,
		"AWS_DEFAULT_REGION=us-east-1",
	)
	_, _ = cmd.CombinedOutput()
}

// S3Usage lists `<bucket>/<prefix>` with the `aws` CLI and returns the object count and the total
// bytes: the S3 footprint of a benchmark run. The CLI is already a hard requirement of
// `scripts/local-s3.sh`, so this needs no S3 client dependency here.
func (c TmbConfig) S3Usage() (objects int, bytes int64, err error) {
	cmd := exec.Command("aws", "--endpoint-url", c.Endpoint, "s3", "ls", "--recursive", "--summarize",
		fmt.Sprintf("s3://%s/%s", c.Bucket, c.Prefix))
	cmd.Env = append(cmd.Environ(),
		"AWS_ACCESS_KEY_ID="+c.AccessKey,
		"AWS_SECRET_ACCESS_KEY="+c.SecretKey,
		"AWS_DEFAULT_REGION=us-east-1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return 0, 0, fmt.Errorf("aws s3 ls: %w: %s", err, out)
	}
	// `--summarize` closes the listing with "Total Objects: N" and "Total Size: B".
	for _, line := range strings.Split(string(out), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "Total Objects":
			objects, _ = strconv.Atoi(strings.TrimSpace(value))
		case "Total Size":
			bytes, _ = strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		}
	}
	return objects, bytes, nil
}
