---
title: Get started with Lightfin Admin
description: Start the admin dashboard, enroll the first administrator, and set up operator invitations and approvals.
---

Use local accounts to give operators access to the Lightfin dashboard. You’ll need a Linux operations host, an HTTPS origin for the dashboard, and a browser with ML-DSA Web Crypto support, such as a current Chromium browser. [Admin runbook](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#get-started-with-the-first-administrator)

## Start the dashboard

1. From `lightfin_engine/`, build the dashboard and server with Bun, Cargo, and a C compiler.

   ```sh
   ./deploy/build-admin.sh
   ```

2. Create `admin.json` with every Raft voter, using the same IDs and private command addresses as the engine. Add the following top-level settings. Replace the example origin with the exact HTTPS origin operators will open, without a trailing slash. Use durable storage for `state_dir` and keep it outside the UI directory. [Voter configuration example](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#build-and-run)

   ```json
   {
     "state_dir": "/var/lib/lightfin-admin/state",
     "local_accounts": {
       "origin": "https://ops.example.com",
       "invitation_approvals_required": 2
     }
   }
   ```

3. Configure the HTTPS proxy on the operations host to serve the dashboard and API from that origin and forward requests to `127.0.0.1:8080`.
4. On the operations host, run the installer from `lightfin_engine/` with the built binary, configuration, and UI. It creates the example state directory with mode `0700` under the service account and starts `lightfin-admin.service`. If you choose a different state path, create it with the same permissions and ownership before starting the service. [Systemd installation and staging](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#install-on-an-operations-host)

   ```sh
   sudo ./deploy/install-systemd.sh admin target/release/lightfin-admin \
     admin.json crates/admin/ui/dist
   ```

## Create the first administrator

1. When the dashboard starts with no enrolled accounts, it writes a one-time code to `state_dir/setup-code`. On the operations host, read it as the admin service user. Substitute your configured state path if it differs from the example.

   ```sh
   sudo -u lightfin-admin cat /var/lib/lightfin-admin/state/setup-code
   ```

   Share the code privately with the person enrolling. Enrollment consumes the code. If the service restarts before enrollment, read the file again for the fresh code.

2. Open the dashboard’s HTTPS origin. Under **Create the first administrator**, enter an **Account ID** and the **One-time setup code**, then select **Generate credentials**. If the account needs market or recovery access, use the same ID in the corresponding operator or approver list in `admin.json`.

   ![First administrator form with an example account ID and an empty setup-code field](../../../assets/admin-getting-started/first-administrator.webp)

3. Save the 24-word sign-in phrase in order and store the three recovery codes separately. Check **I saved the sign-in phrase and recovery codes**, then select **Check saved phrase**.
4. Enter the two numbered words requested by the dashboard and select **Confirm and sign in**. On later visits, use **Sign in** with the same account ID and the full phrase.

   ![Check your saved phrase screen with two numbered word fields and the Confirm and sign in button](../../../assets/admin-getting-started/confirm-phrase.webp)

## Invite operators

1. Under **Account invitations**, enter the operator’s **New account ID** and select **Request invitation**. Select **Can manage invitations** if the operator should be able to request, approve, and issue invitations after enrolling. Set market and recovery permissions separately in `admin.json`.
2. If the request shows **Awaiting approval**, have the required number of other invitation administrators sign in and select **Approve invitation**. Each eligible account can vote once.

   ![Invitation administrator’s view of a pending invitation with zero of one approvals and the Approve invitation button](../../../assets/admin-getting-started/approve-invitation.webp)

3. When the request shows **Ready to issue**, the requester selects **Issue invitation code** and shares the code privately. The code expires after 24 hours and can be used once. **Replace invitation code** invalidates an unused code immediately and starts a fresh 24-hour window.

   ![Requester’s view of an approved invitation with the Issue invitation code button](../../../assets/admin-getting-started/issue-invitation.webp)

4. The operator opens the same dashboard, selects **Set up account**, and enters their account ID and invitation code. They generate and save their credentials, then confirm two words to finish enrollment.

## Configure approvals

Set `local_accounts.invitation_approvals_required` in `admin.json` (installed at `/etc/lightfin/admin.json` by systemd setup). The setting defaults to `1`. Each new request saves the smaller of the configured count and the number of other enrolled invitation administrators. With the example setting of `2`, the first administrator can issue a code immediately. Once a second invitation administrator enrolls, a new request requires one vote. Once there are three invitation administrators, a new request requires two votes. Existing requests keep their saved counts.

Market administration and recovery have separate approval settings. Configure them if you enable those workflows.

| Workflow | Settings in `admin.json` | Who can approve |
| --- | --- | --- |
| Market administration | Set `market_administration.approvals_required` per action (`list`, `pause`, `resume`, `retire`). Each defaults to zero. | Distinct identities in `market_administration.operators`, excluding the requester. |
| Recovery | Set `recovery.approvals_required` for `rebuild_projection`, `restore_cluster`, `pause_and_reconcile`, and `reopen_ingress`. Launches default to zero and reopening ingress defaults to one. | Distinct identities in `recovery.approvers`, excluding the original requester. Launch and ingress votes are separate. |

Lightfin checks at startup that the market and recovery configurations have enough eligible approvers. In both workflows, each new request saves its required counts. Use the same account IDs operators use to sign in. [Market administration configuration](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#manage-markets) · [Recovery configuration](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#run-recovery-jobs)

After changing approval settings in the installed configuration, restart the service. Operators will need to sign in again.

```sh
sudo systemctl restart lightfin-admin.service
```
