package accel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
)

const DefaultBlockSize = 1024 * 1024 // 1 MiB

// FileHashResult holds streaming SHA-256 and optional fixed-size block hashes for a file.
type FileHashResult struct {
	Length      int64    `json:"length"`
	SHA256      string   `json:"sha256"`
	BlockSize   int64    `json:"blockSize,omitempty"`
	BlockHashes []string `json:"blockHashes,omitempty"`
}

// ComputeFileHash streams a file from disk to compute its SHA-256 (and optional 1 MiB block hashes)
// without loading the file into memory. Respects ctx cancellation.
func ComputeFileHash(ctx context.Context, filePath string, withBlocks bool) (*FileHashResult, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	fullHasher := sha256.New()
	var blockHasher = sha256.New()
	var blockFill int64
	var blockHashes []string
	var totalBytes int64

	buf := make([]byte, 256*1024)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, rErr := f.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			totalBytes += int64(n)
			_, _ = fullHasher.Write(chunk)

			if withBlocks {
				for len(chunk) > 0 {
					rem := DefaultBlockSize - blockFill
					take := int64(len(chunk))
					if take > rem {
						take = rem
					}
					_, _ = blockHasher.Write(chunk[:take])
					blockFill += take
					chunk = chunk[take:]
					if blockFill == DefaultBlockSize {
						blockHashes = append(blockHashes, hex.EncodeToString(blockHasher.Sum(nil)))
						blockHasher.Reset()
						blockFill = 0
					}
				}
			}
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return nil, fmt.Errorf("read %s: %w", filePath, rErr)
		}
	}

	if withBlocks && blockFill > 0 {
		blockHashes = append(blockHashes, hex.EncodeToString(blockHasher.Sum(nil)))
	}

	res := &FileHashResult{
		Length: totalBytes,
		SHA256: hex.EncodeToString(fullHasher.Sum(nil)),
	}
	if withBlocks {
		res.BlockSize = DefaultBlockSize
		res.BlockHashes = blockHashes
	}
	return res, nil
}
