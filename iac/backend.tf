# El bucket de estado independiente debe existir antes de init.
# Los valores de bucket, key y región se reciben por -backend-config.
terraform {
  backend "s3" {}
}
