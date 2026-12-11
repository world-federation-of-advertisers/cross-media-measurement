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

To keep workers available during a network move, add a separate worker group
to your Terraform configuration while keeping the original group. Do this only
when the two groups run compatible workers. For the first upgrade to the new
VID output format, follow the [maintenance procedure](../../../../../../../docs/edpaggregator/deployment-guide.md#maintenance-procedure-for-the-vid-labeling-upgrade)
instead.

In the second call to the `mig/vid-labeling` module, copy the original group's
other inputs, including its worker image, command, and reader revision checks.
Change the following inputs. In this example, `var.existing_vid_subscription`
is the name of the existing worker subscription, and
`var.replacement_subnetwork` is the name of the new subnet.

```hcl
managed_instance_group_name = "vid-labeler-new"
base_instance_name          = "vid-labeler-new"
instance_template_name      = "vid-labeler-new"
mig_service_account_name    = "vid-labeler-new"
subnetwork_name             = var.replacement_subnetwork
subscription_id             = var.existing_vid_subscription
```

Do not add a second `vid_labeling_workers` entry to the EDP Aggregator module
for this move: that entry provisions its own queue. Grant the new service
account the same workload access needed to consume the existing subscription
and use the worker's storage, secrets, and attestation settings. Apply with both
groups in the configuration. Verify that workers in the new group can start and
complete work from the existing subscription before retiring the original group
in a separate apply. If the new group fails to start or process work, keep the
original group. Use a maintenance window if your deployment cannot run both
groups against the same subscription.
