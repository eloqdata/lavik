<!-- Copyright (C) 2026 EloqData Inc. SPDX-License-Identifier: Apache-2.0 -->

# Start with Lavik Admin

This archive includes Lavik Admin and the local `lavik-ctl` client.
Admin downloads server packages for the target machines during deployment.
On Linux, the Admin launcher uses the included Node.js runtime. On macOS,
install Node.js 24.15 or newer; the same launcher runs Admin locally and
installs Linux binaries on your hosts over SSH. No npm installation is needed.

From the extracted directory:

```sh
./lavik-admin
```

Open http://localhost:4173 and sign in with the access token printed in your
terminal. Keep this terminal running. The private workspace defaults to
`~/.local/share/lavik-admin`; set `LAVIK_ADMIN_DATA` to use a different directory.
Stopping Admin does not stop your clusters.

## Try a demo cluster

Start Docker Desktop on macOS, or Docker Engine with Compose v2 on Linux.
In Admin choose **Create cluster → Try a demo cluster**. The button checks Docker,
prepares its runtime image, downloads and verifies the minimal server archive, starts
three Meta voters and three Data nodes, and creates `demo-cluster`. The browser
shows progress and retryable errors, then offers **Open demo dashboard**.
The Admin you already started remains the only Admin; no source checkout or
separate setup command is needed. The download matches Docker’s architecture
and uses this Admin release’s tag, or nightly for a development build.

Allow about 3 GiB for Data files plus release/runtime storage. Docker must run
Linux containers with io_uring support (Linux 6.1+). Use a local Docker context;
remote Docker engines are rejected. Each workspace has its own project and
Docker-allocated private network. Admin reaches nodes through `docker exec`,
including on macOS; it does not require a Linux `lavik-ctl` running on the Mac,
published node ports, or direct routing into Docker's network.

You can leave the setup page while Admin works. After an interruption, return to
**Try a demo cluster** to retry using the retained volumes and original release.
Uncertain cluster initialization is only observed, never blindly repeated.
Use **Remove cluster → Permanently tear down deployment** to delete the demo's
nodes and volumes while keeping this Admin and unrelated Docker projects running.

## Prepare hosts

Use existing AMD64 or ARM64 Linux hosts with Python 3, Linux 6.1 or newer,
and io_uring enabled. The SSH deployment preflight requires glibc 2.38 or
newer on each remote host. Check the version on the target host with
`getconf GNU_LIBC_VERSION`. Admin needs outbound
HTTPS to GitHub and node hosts need SSH access from the Admin computer.
Cluster IPs and the ports shown at review must be reachable between hosts on
a trusted private network. Provisioning uses kernel networking, with io_uring file storage or SPDK.

In **Create cluster → Set up machines → Prepare hosts**, paste the host list, set the SSH user,
and provide a login password or a private-key path on the Admin computer
(optionally its passphrase). Admin installs its own public key and verifies a
fresh passwordless login. Use separate batches for different credentials.
The initial password/passphrase is not saved. First connections trust and
save the host's SSH key; changed keys stop the connection. Prepared hosts
remain available for additional clusters and followers. **Admin SSH access
verified** refers to Admin's workspace key. To log in from your terminal with
that key, use `ssh -i /PATH/TO/ADMIN_WORKSPACE/ssh/identity/id_ed25519 USER@HOST`
(and `-p PORT` if needed). A plain `ssh USER@HOST` uses your usual SSH identities.

For the default systemd user services, run this once on each host as its SSH
user, then reconnect:

```sh
sudo loginctl enable-linger "$USER"
```

Admin does not enable passwordless sudo or change the host's SSH policy.
Use an existing key when the host does not allow password login.

## Create and manage

1. **Prepare hosts:** enter the initial login, click **Prepare hosts**, select
   hosts with verified access, and **Continue to node placement**.
2. **Node placement:** name the cluster and choose `nightly` or a GitHub release.
   Confirm private cluster IPs, then map each Meta voter/primary/follower to a
   prepared host. Defaults give one primary, two followers, and three voters.
3. Use three separate hosts for host-level redundancy. Advanced settings
   expose workers, storage size, ports, and client mode. **Service lifecycle**
   is visible in Node placement; use **Development processes** for Docker labs.
4. **Check hosts & review**, resolve any prerequisites, inspect ports, type the
   cluster name, and deploy. **Operations** tracks progress to readiness.
5. Use **Dashboard**, **Topology**, and **Send command**.
   Repeat setup to create additional independent clusters.

In **Topology**, **Add replica → Deploy on a host** installs the cluster's
pinned release and waits for the new follower to synchronize. You can also
attach an already-running node. **Remove** unassigns a follower and retains
its process and files. Stop its service separately when no longer needed.
Older releases without safe membership APIs support setup and monitoring;
Admin disables resizing and controlled failover for them.

Admin installs under `~/.local/share/lavik/clusters/CLUSTER` on each host by
default. It refuses existing unowned directories and never overwrites a data
file. Service names follow `lavik-CLUSTER-NODE.service`; inspect them with
`systemctl --user status` and `journalctl --user -u SERVICE`. The
**Development processes** lifecycle option is for lab containers and does not restart
nodes after crashes or reboot.

## Share the workspace with the CLI

Leave Admin running and open another terminal in this directory:

```sh
./lavik-admin ctl fleet-hosts
./lavik-admin ctl fleet-list
./lavik-admin ctl fleet-status CLUSTER
./lavik-admin ctl fleet-operations CLUSTER
```

On Linux, `lavik-ctl --socket ~/.local/share/lavik-admin/admin.sock fleet-list`
uses the same catalog and operation records. The launcher helper also works
on macOS, where the Linux `lavik-ctl` executable itself cannot run.

An interrupted operation may be **Uncertain**. Inspect its details before
using **Retry original request**; Admin preserves its identity and never
blindly repeats cluster initialization. Back up the entire private Admin
workspace while Admin is stopped, including its `ssh/` identity/trust files
and retained release cache, plus
each cluster's separate Meta and Data files.

For connection profiles, automation, recovery, and Docker verification, see
[the operations guide](https://github.com/eloqdata/lavik/blob/main/docs/operations/lavik-admin.md).


## Storage, monitoring, and existing clusters

Production node placement offers file storage or automatic SPDK preparation of
explicitly selected dedicated NVMe controllers. SPDK requires root SSH, IOMMU
isolation, fresh single-namespace media, and one Data node per physical host.
Host checks report unsupported configurations before deployment; the review
requires explicit controller confirmation. Follow the repository’s
[SPDK setup instructions](https://github.com/eloqdata/lavik/blob/main/docs/operations/lavik-admin.md#spdk-on-dedicated-data-hosts)
for prerequisites and resource ownership.

Select prepared monitoring hosts to provision Prometheus and Grafana with the
Lavik dashboard. They need Docker Engine, Compose v2, and image registry access
or cached images. Grafana defaults to the private IP at port 3000; its generated
password is in `monitoring/grafana-password` under the remote deployment
folder. Prometheus defaults to localhost:9090. Monitoring ports are configurable.

For a cluster created with `lavik-ctl`, choose **Connect existing cluster**,
enter Meta Admin addresses, and click **Test connection**. Review the discovered
state, then **Connect cluster**. This flow leaves cluster state and storage intact.
