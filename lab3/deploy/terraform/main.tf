terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "instance_count" {
  type    = number
  default = 8
}

variable "instance_type" {
  type    = string
  default = "t3.micro"
}

variable "ssh_key_name" {
  type    = string
  default = "lab3-chord-key"
}

variable "ssh_public_key_path" {
  type    = string
  default = "~/.ssh/id_ed25519.pub"
}

variable "allowed_ssh_cidr" {
  type    = string
  default = "0.0.0.0/0"
}

variable "chord_image" {
  type    = string
  default = "frankcox/chord:v3"
}

variable "chord_port_from" {
  type    = number
  default = 4170
}

variable "chord_port_to" {
  type    = number
  default = 4199
}

data "aws_vpc" "default" {
  default = true
}

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

# Uploads local SSH public key for passwordless SSH access.
resource "aws_key_pair" "chord" {
  key_name   = var.ssh_key_name
  public_key = file(pathexpand(var.ssh_public_key_path))
}

# Allows SSH from allowed_ssh_cidr and Chord TCP traffic only between nodes in this security group.
resource "aws_security_group" "chord_sg" {
  name        = "lab3-chord-sg"
  description = "SSH and inter-node Chord TCP traffic"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH access"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.allowed_ssh_cidr]
  }

  ingress {
    description = "Chord inter-node TCP within security group"
    from_port   = var.chord_port_from
    to_port     = var.chord_port_to
    protocol    = "tcp"
    self        = true
  }

  egress {
    description = "Outbound internet access for Docker pull"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name    = "lab3-chord-sg"
    Project = "TDA596-Lab3"
  }
}

# Provisions N EC2 instances with Docker pre-installed and the Chord image pre-pulled.
resource "aws_instance" "chord_node" {
  count                       = var.instance_count
  ami                         = data.aws_ami.al2023.id
  instance_type               = var.instance_type
  key_name                    = aws_key_pair.chord.key_name
  vpc_security_group_ids      = [aws_security_group.chord_sg.id]
  associate_public_ip_address = true

  user_data = <<-EOF
    #!/bin/bash
    set -euxo pipefail
    dnf install -y docker
    systemctl enable --now docker
    usermod -aG docker ec2-user
    docker pull ${var.chord_image}
    mkdir -p /home/ec2-user/chord-files
    printf 'Hello from AWS EC2 node-%d!\n' ${count.index} > /home/ec2-user/chord-files/Hello.txt
    printf 'Alpha cloud payload\n' > /home/ec2-user/chord-files/Alpha.txt
    printf 'Beta cloud payload\n'  > /home/ec2-user/chord-files/Beta.txt
    chown -R ec2-user:ec2-user /home/ec2-user/chord-files
  EOF

  tags = {
    Name    = "lab3-chord-${count.index}"
    Project = "TDA596-Lab3"
  }
}

output "bootstrap_private_ip" {
  value = aws_instance.chord_node[0].private_ip
}

output "chord_image" {
  value = var.chord_image
}

output "nodes" {
  value = [
    for idx, inst in aws_instance.chord_node : {
      index      = idx
      name       = inst.tags["Name"]
      public_ip  = inst.public_ip
      private_ip = inst.private_ip
      ssh        = "ssh ec2-user@${inst.public_ip}"
    }
  ]
}

output "docker_commands" {
  value = [
    for idx, inst in aws_instance.chord_node : (
      idx == 0
      ? "docker run --rm -it --network host -v ~/chord-files:/data ${var.chord_image} -a ${inst.private_ip} -p ${var.chord_port_from} --ts 1000 --tff 300 --tcp 1000 -r 4"
      : "docker run --rm -it --network host -v ~/chord-files:/data ${var.chord_image} -a ${inst.private_ip} -p ${var.chord_port_from} --ja ${aws_instance.chord_node[0].private_ip} --jp ${var.chord_port_from} --ts 1000 --tff 300 --tcp 1000 -r 4"
    )
  ]
}
