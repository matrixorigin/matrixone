// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ckp

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/tools/toolfs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/spf13/cobra"
)

func exportAccountCommand(storage *toolfs.StorageOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "export-acct-429 INPUT.acct OUTPUT.acct",
		Short: "Export a local GC account file for the 4.2.9 reader without modifying the original",
		Long:  "Convert a local copy of a GC account index to the 4.2.9 block layout. This does not migrate pending catalog state or guarantee PITR safety on older binaries.",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if storage.IsRemote() {
				return fmt.Errorf("export-acct-429 only accepts local files")
			}
			kind, err := kindFromFlags(cmd)
			if err != nil {
				return err
			}
			input, output := args[0], args[1]
			if filepath.Ext(input) != ".acct" || filepath.Ext(output) != ".acct" {
				return fmt.Errorf("both paths must end in .acct")
			}
			if _, err := os.Lstat(output); !os.IsNotExist(err) {
				if err != nil {
					return err
				}
				return fmt.Errorf("output already exists: %s", output)
			}
			info, err := os.Stat(input)
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("expected a regular .acct file")
			}
			ctx := cmd.Context()
			src, err := objectio.NewOfflineFS(ctx, filepath.Dir(input), kind)
			if err != nil {
				return err
			}
			defer src.Close(ctx)
			// Publish only a complete export. Link also rejects a concurrently created output.
			dir, err := os.MkdirTemp(filepath.Dir(output), ".acct-export-*")
			if err != nil {
				return err
			}
			defer os.RemoveAll(dir)
			dst, err := objectio.NewOfflineFS(ctx, dir, kind)
			if err != nil {
				return err
			}
			defer dst.Close(ctx)
			name := filepath.Base(input)
			if err := logtail.ExportLegacyTableInfo(ctx, src, dst, name); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return os.Link(filepath.Join(dir, name), output)
		},
	}
}
