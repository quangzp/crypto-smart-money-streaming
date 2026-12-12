variable "project_id" {
  description = "GCP project ID (tạo trong console, đã gắn billing account dùng thử $300)"
  type        = string
}

variable "region" {
  description = "Region gần VN nhất: Singapore"
  type        = string
  default     = "asia-southeast1"
}

variable "zones" {
  description = "3 zone = 3 failure domain thật cho Kafka/Cassandra (RF=3), MinIO (EC:2). Zone đầu chứa control-plane."
  type        = list(string)
  default     = ["asia-southeast1-a", "asia-southeast1-b", "asia-southeast1-c"]
}

variable "cluster_name" {
  type    = string
  default = "smart-money"
}

variable "data_machine_type" {
  description = "Máy cho node pool dữ liệu (1 node mỗi zone). e2-standard-4 = 4 vCPU / 16 GB."
  type        = string
  default     = "e2-standard-4"
}

variable "data_nodes_per_zone" {
  description = "Số node pool dữ liệu MỖI zone. Pool rải 3 zone nên tổng node = 3 × giá trị này."
  type        = number
  default     = 1
}

variable "data_max_nodes_per_zone" {
  description = "Trần autoscale của pool dữ liệu MỖI zone. Lớn hơn data_nodes_per_zone thì Cluster Autoscaler tự thêm node khi pod Pending."
  type        = number
  default     = 2
}

variable "data_disk_gb" {
  description = "Boot disk mỗi node (image + log). PV dữ liệu là PD riêng."
  type        = number
  default     = 50
}

variable "spot_pool_enabled" {
  description = "Node pool Spot cho Spark executor (batch) — rẻ ~60-90%, có thể bị thu hồi bất cứ lúc nào."
  type        = bool
  default     = true
}

variable "spot_machine_type" {
  type    = string
  default = "e2-standard-4"
}

variable "spot_max_nodes" {
  description = "Trần autoscale của pool Spot. Tổng vCPU = 3×data + max×spot phải nằm trong quota CPUS của project."
  type        = number
  default     = 1
}

variable "billing_account_id" {
  description = "Billing account (dạng XXXXXX-XXXXXX-XXXXXX) để tạo budget cảnh báo. Để trống = không tạo budget."
  type        = string
  default     = ""
}

variable "budget_amount" {
  description = "Ngưỡng budget theo budget_currency. Email cảnh báo ở 25/50/80/100% chi thực tế và khi dự báo vượt 100%."
  type        = number
  default     = 60
}

variable "budget_currency" {
  description = "Phải trùng tiền tệ của billing account (gcloud billing accounts describe ... --format='value(currencyCode)')."
  type        = string
  default     = "USD"
}

variable "auto_pause_hour" {
  description = "Giờ Cloud Scheduler tự pause node pool mỗi ngày (0-23, theo auto_pause_time_zone). -1 = tắt."
  type        = number
  default     = 1
}

variable "budget_auto_pause" {
  description = "Chi trong tháng chạm 100% budget → Cloud Function tự pause node pool (như gcp.sh pause). Cần billing_account_id."
  type        = bool
  default     = true
}

variable "auto_pause_time_zone" {
  type    = string
  default = "Asia/Ho_Chi_Minh"
}
