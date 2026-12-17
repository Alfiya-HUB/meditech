# MediStock — Cloud-Based Medical Inventory Management and Automated Stock Monitoring System

MediStock is a beginner-friendly, production-structured hospital pharmacy inventory web application built with **Python Flask**, **HTML5/CSS3**, **Amazon EC2**, **Amazon DynamoDB**, **AWS IAM**, and **Amazon SNS** (default Region: `us-east-1`).

---

## 1. Project Overview & Problem Statement

Traditional hospital medicine tracking relies on manual spreadsheets and periodic physical counts, leading to stale records, missed expiry dates, and unexpected stockouts. MediStock centralizes inventory management in the cloud so authorized pharmacy teams can:

- Authenticate securely with role-based access (`admin` and `staff`).
- Track medicines across **multiple batches** with independent quantities and expiry dates.
- Automatically exclude **expired batches** from usable stock counts without silently deleting audit records.
- Monitor real-time stock against minimum thresholds on a DynamoDB-backed dashboard.
- Automatically trigger **Amazon SNS** email notifications when usable stock drops below threshold—with stateful deduplication to prevent repeat emails on page refreshes, and automatic re-arming when stock is replenished.

---

## 2. Documented Assumptions

1. **Two-Role Model (`admin` and `staff`)**:
   - The **first user** registered in an empty `medistock_users` DynamoDB table is automatically assigned `admin` so students can bootstrap administration without manual database seeding.
   - All subsequent public registrations receive the `staff` role.
   - `admin` users manage user roles/activation (`/users`), can manually trigger SNS alerts (`/low-stock`), and can delete any medicine or batch.
   - `staff` users can manage inventory and batches, and can delete only records they created (`created_by` ownership check).
2. **Threshold Evaluation Rule**:
   - `usable_qty == 0` &rarr; **Out of Stock**
   - `0 < usable_qty < min_threshold` &rarr; **Low Stock**
   - `usable_qty >= min_threshold` &rarr; **In Stock**
3. **Lab HTTP vs Production HTTPS**:
   - Student lab deployments on EC2 typically serve HTTP on port `5000` (or `80`), so `.env.example` sets `SESSION_COOKIE_SECURE=False` by default. For production HTTPS (behind an Application Load Balancer or Nginx + TLS certificate), set `SESSION_COOKIE_SECURE=True`.

---

## 3. Architecture Diagram

```mermaid
flowchart TD
    U[User Browser] -->|HTTP/HTTPS| EC2[Amazon EC2 Instance]
    EC2 -->|Gunicorn + systemd| FLASK[Python Flask App: app.py]
    FLASK -->|Assumes Role via IMDSv2| IAM[AWS IAM Instance Profile]
    IAM -->|Least-Privilege Policy| DDB[(Amazon DynamoDB)]
    IAM -->|sns:Publish| SNS[Amazon SNS Topic]
    DDB --> T1[medistock_users]
    DDB --> T2[medistock_medicines + GSIs]
    DDB --> T3[medistock_activity]
    SNS -->|Email Subscription| EMAIL[Pharmacy Staff Email]
```

---

## 4. DynamoDB Schema (`us-east-1`)

| Table Name | Partition Key | Sort Key | Global Secondary Indexes (GSIs) | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `medistock_users` | `email` (S) | — | — | User profiles, `scrypt` password hashes, role, active state |
| `medistock_medicines` | `medicine_id` (S) | `sk` (S) | `record_type-name-index` (`record_type` S, `name_lower` S)<br>`record_type-expiry-index` (`record_type` S, `expiry_date` S) | Medicine `META` items, `BATCH#<id>` items, threshold & SNS alert state, optimistic `version` |
| `medistock_activity` | `log_type` (S) | `timestamp_id` (S) | — | Reverse-chronological audit log of inventory, auth, and SNS events |

**Billing mode**: Select **On-demand** (`PAY_PER_REQUEST`) for low-cost student labs.

---

## 5. Least-Privilege IAM Policy

Attach the policy in [`deploy/iam-policy-medistock.json`](deploy/iam-policy-medistock.json) to an IAM Role (`MediStockEC2Role`) and assign it as the EC2 Instance Profile. Replace `YOUR_ACCOUNT_ID` with your 12-digit AWS account ID:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "MediStockDynamoDBTablesAndIndexes",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:BatchWriteItem",
        "dynamodb:Query",
        "dynamodb:Scan",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:us-east-1:YOUR_ACCOUNT_ID:table/medistock_users",
        "arn:aws:dynamodb:us-east-1:YOUR_ACCOUNT_ID:table/medistock_medicines",
        "arn:aws:dynamodb:us-east-1:YOUR_ACCOUNT_ID:table/medistock_medicines/index/*",
        "arn:aws:dynamodb:us-east-1:YOUR_ACCOUNT_ID:table/medistock_activity"
      ]
    },
    {
      "Sid": "MediStockSNSPublishAlerts",
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:medistock-low-stock-alerts"
    }
  ]
}
```

> **Security Note:** Never hardcode `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in `.env`, `app.py`, or GitHub. Boto3 automatically retrieves temporary credentials from the EC2 IAM Instance Profile.

---

## 6. Amazon SNS Notification Behavior

- Topic name: `medistock-low-stock-alerts` (Standard topic in `us-east-1`).
- Subscribe a pharmacy email address and **click the confirmation link** in the AWS confirmation email (`Status` must become `Confirmed`).
- Alerts include only operational medicine metadata (Medicine ID, Name, Category, Manufacturer, Usable Quantity, Threshold, UTC timestamp)—never patient or personal user data.
- **Important:** A successful `sns.publish()` API response returns a `MessageId`, meaning Amazon SNS accepted the notification request. Actual email delivery also depends on subscription confirmation status and downstream spam filtering.

---

## 7. Quick EC2 Deployment Summary (Amazon Linux 2023)

1. Connect to your EC2 instance (`t3.micro` / `t2.micro`) with `MediStockEC2Role` attached and TCP port `5000` allowed in the Security Group:
   ```bash
   ssh -i /path/to/your-key.pem ec2-user@YOUR_EC2_PUBLIC_IP
   ```
2. Install Git and Python 3:
   ```bash
   sudo dnf update -y
   sudo dnf install -y git python3 python3-pip
   ```
3. Clone your GitHub repository and set up the virtual environment:
   ```bash
   git clone https://github.com/YOUR_GITHUB_USERNAME/medistock.git MediStock
   cd MediStock
   python3 -m venv venv
   source venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```
4. Create `.env` from `.env.example`:
   ```bash
   cp .env.example .env
   python3 -c "import secrets; print(secrets.token_hex(32))"
   nano .env
   ```
   Set `FLASK_SECRET_KEY` and `SNS_TOPIC_ARN` with your real values.
5. Test Gunicorn interactively first:
   ```bash
   set -a; source .env; set +a
   gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   ```
   Press `Ctrl+C` after verifying `http://YOUR_EC2_PUBLIC_IP:5000/health`.
6. Install and enable the `systemd` service:
   ```bash
   sudo cp deploy/medistock.service /etc/systemd/system/medistock.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now medistock
   sudo systemctl status medistock
   ```
7. Inspect logs at any time:
   ```bash
   sudo journalctl -u medistock -f
   ```

For Ubuntu EC2 instances (`ubuntu` user), update `User=ubuntu`, `Group=ubuntu`, and paths (`/home/ubuntu/MediStock`) inside `/etc/systemd/system/medistock.service`.

---

## 8. Updating the Application via GitHub

```bash
cd ~/MediStock
git pull origin main
source venv/bin/activate
pip install -r requirements.txt
sudo systemctl restart medistock
sudo systemctl status medistock
```

---

## 9. Troubleshooting Quick Reference

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `AccessDeniedException` on DynamoDB/SNS | EC2 IAM role missing or wrong ARN/Account ID | Attach `MediStockEC2Role` to EC2 and verify `YOUR_ACCOUNT_ID` in IAM JSON |
| `ResourceNotFoundException` | Missing DynamoDB table, wrong GSI name, or wrong Region | Verify all 3 tables & 2 GSIs exist in `us-east-1` (or match `.env`) |
| Stock updated, SNS email not received | Subscription `PendingConfirmation`, wrong `SNS_TOPIC_ARN`, or spam folder | Confirm SNS email subscription in AWS Console & check spam folder |
| CSRF 403 error on login/forms | Stale browser tab or mismatched Gunicorn worker secret | Ensure `FLASK_SECRET_KEY` is set in `.env` and restart `medistock` |
| Site unreachable on `:5000` | Security Group inbound rule missing or `medistock` service stopped | Allow TCP `5000` in EC2 Security Group and check `journalctl -u medistock` |
