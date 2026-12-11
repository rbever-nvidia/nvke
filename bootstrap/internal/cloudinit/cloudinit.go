// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cloudinit

import (
	"encoding/json"
	"fmt"

	"sigs.k8s.io/yaml"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
)

// Input defines all inputs used to render cloud-init user data.
type Input struct {
	ClusterName  string
	MachineName  string
	WriteFiles   []bootstrapv1alpha1.File
	BootCommands []string
	RunCommands  []string
	Users        []bootstrapv1alpha1.User
	NTP          bootstrapv1alpha1.NTP
	DiskSetup    bootstrapv1alpha1.DiskSetup
	Mounts       []bootstrapv1alpha1.MountPoints
}

type cloudConfig struct {
	WriteFiles []cloudFile                     `json:"write_files,omitempty"`
	BootCmd    []string                        `json:"bootcmd,omitempty"`
	RunCmd     []string                        `json:"runcmd,omitempty"`
	NTP        *cloudNTP                       `json:"ntp,omitempty"`
	Users      []cloudUser                     `json:"users,omitempty"`
	DiskSetup  map[string]cloudDiskSetup       `json:"disk_setup,omitempty"`
	FSSetup    []cloudFSSetup                  `json:"fs_setup,omitempty"`
	Mounts     []bootstrapv1alpha1.MountPoints `json:"mounts,omitempty"`
}

type cloudFile struct {
	Path        string                     `json:"path"`
	Owner       string                     `json:"owner,omitempty"`
	Permissions string                     `json:"permissions,omitempty"`
	Encoding    bootstrapv1alpha1.Encoding `json:"encoding,omitempty"`
	Append      *bool                      `json:"append,omitempty"`
	Defer       *bool                      `json:"defer,omitempty"`
	Content     string                     `json:"content"`
}

type cloudNTP struct {
	Enabled *bool    `json:"enabled,omitempty"`
	Servers []string `json:"servers,omitempty"`
}

type cloudUser struct {
	Name              string   `json:"name"`
	Passwd            string   `json:"passwd,omitempty"`
	Gecos             string   `json:"gecos,omitempty"`
	Groups            string   `json:"groups,omitempty"`
	HomeDir           string   `json:"homedir,omitempty"`
	Inactive          *bool    `json:"inactive,omitempty"`
	LockPassword      *bool    `json:"lock_passwd,omitempty"`
	Shell             string   `json:"shell,omitempty"`
	PrimaryGroup      string   `json:"primary_group,omitempty"`
	Sudo              string   `json:"sudo,omitempty"`
	SSHAuthorizedKeys []string `json:"ssh_authorized_keys,omitempty"`
}

type cloudDiskSetup struct {
	TableType string `json:"table_type,omitempty"`
	Layout    any    `json:"layout,omitempty"`
	Overwrite *bool  `json:"overwrite,omitempty"`
}

type cloudFSSetup struct {
	Label      string   `json:"label,omitempty"`
	Filesystem string   `json:"filesystem"`
	Device     string   `json:"device"`
	Partition  string   `json:"partition,omitempty"`
	Overwrite  *bool    `json:"overwrite,omitempty"`
	ReplaceFS  string   `json:"replace_fs,omitempty"`
	ExtraOpts  []string `json:"extra_opts,omitempty"`
}

// Render generates cloud-config user data, exposing nvke.cluster_name and
// nvke.machine_name in cloud-init's Jinja context.
func Render(in Input) ([]byte, error) {
	nvkeVars, err := json.Marshal(map[string]string{
		"cluster_name": in.ClusterName,
		"machine_name": in.MachineName,
	})
	if err != nil {
		return nil, fmt.Errorf("marshaling nvke Jinja variables: %w", err)
	}

	doc := cloudConfig{
		WriteFiles: buildWriteFiles(in.WriteFiles),
		BootCmd:    in.BootCommands,
		RunCmd:     in.RunCommands,
		Users:      buildUsers(in.Users),
		DiskSetup:  buildDiskSetup(in.DiskSetup.Partitions),
		FSSetup:    buildFSSetup(in.DiskSetup.Filesystems),
		Mounts:     in.Mounts,
	}
	if in.NTP.IsDefined() {
		doc.NTP = &cloudNTP{
			Enabled: in.NTP.Enabled,
			Servers: in.NTP.Servers,
		}
	}

	body, err := yaml.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("marshaling cloud-config YAML: %w", err)
	}

	header := fmt.Sprintf("## template: jinja\n#cloud-config\n# {%% set nvke = %s %%}\n", nvkeVars)
	out := make([]byte, 0, len(header)+len(body))
	out = append(out, header...)
	out = append(out, body...)
	return out, nil
}

func buildWriteFiles(files []bootstrapv1alpha1.File) []cloudFile {
	if len(files) == 0 {
		return nil
	}
	out := make([]cloudFile, 0, len(files))
	for _, f := range files {
		out = append(out, cloudFile{
			Path:        f.Path,
			Owner:       f.Owner,
			Permissions: f.Permissions,
			Encoding:    f.Encoding,
			Append:      f.Append,
			Defer:       f.Defer,
			Content:     f.Content,
		})
	}
	return out
}

func buildUsers(users []bootstrapv1alpha1.User) []cloudUser {
	if len(users) == 0 {
		return nil
	}
	out := make([]cloudUser, 0, len(users))
	for _, u := range users {
		out = append(out, cloudUser{
			Name:              u.Name,
			Passwd:            u.Passwd,
			Gecos:             u.Gecos,
			Groups:            u.Groups,
			HomeDir:           u.HomeDir,
			Inactive:          u.Inactive,
			LockPassword:      u.LockPassword,
			Shell:             u.Shell,
			PrimaryGroup:      u.PrimaryGroup,
			Sudo:              u.Sudo,
			SSHAuthorizedKeys: u.SSHAuthorizedKeys,
		})
	}
	return out
}

func buildDiskSetup(partitions []bootstrapv1alpha1.Partition) map[string]cloudDiskSetup {
	if len(partitions) == 0 {
		return nil
	}
	out := make(map[string]cloudDiskSetup, len(partitions))
	for _, p := range partitions {
		var layout any = p.Layout
		if len(p.DiskLayout) > 0 {
			items := make([]any, 0, len(p.DiskLayout))
			for _, s := range p.DiskLayout {
				if s.PartitionType != "" {
					items = append(items, []any{s.Percentage, cloudInitPartitionType(s.PartitionType)})
				} else {
					items = append(items, s.Percentage)
				}
			}
			layout = items
		}
		out[p.Device] = cloudDiskSetup{
			TableType: p.TableType,
			Layout:    layout,
			Overwrite: p.Overwrite,
		}
	}
	return out
}

func buildFSSetup(filesystems []bootstrapv1alpha1.Filesystem) []cloudFSSetup {
	if len(filesystems) == 0 {
		return nil
	}
	out := make([]cloudFSSetup, 0, len(filesystems))
	for _, fs := range filesystems {
		out = append(out, cloudFSSetup{
			Label:      fs.Label,
			Filesystem: fs.Filesystem,
			Device:     fs.Device,
			Partition:  fs.Partition,
			Overwrite:  fs.Overwrite,
			ReplaceFS:  fs.ReplaceFS,
			ExtraOpts:  fs.ExtraOpts,
		})
	}
	return out
}

func cloudInitPartitionType(partitionType string) string {
	switch partitionType {
	case bootstrapv1alpha1.PartitionTypeLinux:
		return "83"
	case bootstrapv1alpha1.PartitionTypeLinuxSwap:
		return "82"
	case bootstrapv1alpha1.PartitionTypeLinuxRAID:
		return "fd"
	case bootstrapv1alpha1.PartitionTypeLVM:
		return "8e"
	case bootstrapv1alpha1.PartitionTypeFat32:
		return "0c"
	case bootstrapv1alpha1.PartitionTypeNTFS:
		return "07"
	case bootstrapv1alpha1.PartitionTypeLinuxExtended:
		return "85"
	default:
		return partitionType
	}
}
