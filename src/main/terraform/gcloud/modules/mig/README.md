
# EDP Aggregator System

This Terraform module deploys the EDP Aggregator components on a Google Cloud Managed Instance Group (MIG) backed by Confidential VMs.

The module provisions:

- A **service account** for the MIG, with IAM bindings for Pub/Sub, Secret Manager, logging, and Confidential Computing.
- A **Confidential VM instance template**, configured with:
    - AMD SEV-enabled confidential compute
    - Shielded VM secure boot
    - Logging and monitoring enabled
    - Metadata for signed container images and runtime configuration
- A **regional Managed Instance Group**, using the above instance template.
- A **Pub/Sub autoscaler** that scales instances based on the number of undelivered messages in a subscription.

## Network configuration and group replacement

Routine image and VM configuration changes roll through the existing managed
instance group. Changing the network or subnetwork requires a new group.

For a network change during a maintenance window, let in-flight work finish.
Set `subnetwork_name` to the new subnetwork and choose a new
`managed_instance_group_name`. Review the Terraform plan before applying:
Terraform removes the old group before creating the replacement, so workers
will be unavailable until the new group is ready. Resume work once the new
group can process it.

To keep workers available, keep the original group in the configuration and
add a second instance of this module on the new subnetwork. Give it distinct
`managed_instance_group_name`, `instance_template_name`, `base_instance_name`,
and `mig_service_account_name` values. Configure compatible workers that use the
same work source, and grant the new worker identity access to that source and
any other resources the workers need. Verify that the new group can process
work before removing the original group in a separate apply. If your
deployment cannot run both groups against the same work source, use a
maintenance window.
