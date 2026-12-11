# VID labeling worker groups

This is the VID labeling variant of the [shared managed instance group
module](../README.md). The linked Terraform files maintain the same resources,
inputs, and outputs. Only the group lifecycle differs: the group waits for the
required readers before starting or rolling its workers. The existing group
still rolls through routine image and VM configuration updates.

## Network and group replacement

Changing the network or subnet requires a replacement group. If you replace
a VID labeling worker group during a maintenance window, hold new work and
let active work finish. Configure the new subnet and choose a new
`managed_instance_group_name` for the worker group. Review the Terraform
plan: the original group is removed before the replacement is created.
Resume work after the replacement can process it.

To keep workers available, create a second group on the new subnet, with a
distinct group name, base instance name, template name prefix, and service
account. Configure compatible workers to consume the same work and grant
their service account the required access. Verify that they can process work
before removing the original group in a separate apply. Use a maintenance
window if your deployment cannot configure two groups for the same work.
