# frozen_string_literal: true

require_relative "lib/sqs_bulk_consumer/version"

Gem::Specification.new do |spec|
  spec.name = "sqs_bulk_consumer"
  spec.version = SqsBulkConsumer::VERSION
  spec.authors = ["Yuhei Okazaki"]
  spec.summary = "Collects hundreds of messages from an SQS standard queue and hands them to one handler call"
  spec.homepage = "https://github.com/yuuu/sqs_bulk_consumer"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.2"
  spec.files = Dir.chdir(__dir__) { Dir["lib/**/*.rb", "README.md", "LICENSE"] }
  spec.require_paths = ["lib"]

  spec.metadata["source_code_uri"] = spec.homepage
  spec.metadata["rubygems_mfa_required"] = "true"

  # Prevents an accidental push to RubyGems.org until the release is decided.
  spec.metadata["allowed_push_host"] = "https://rubygems.invalid"

  spec.add_dependency "aws-sdk-sqs", "~> 1.74"
end
