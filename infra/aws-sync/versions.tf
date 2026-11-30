terraform {
  required_version = "~> 1.11"

  required_providers {
    aws = {
      source = "hashicorp/aws"
      # 6.x reads profiles created with `aws login` (login_session); 5.x does not.
      version = "~> 6.0"
    }
  }
}
