# Overview
This repository is built on Snakemake v8.25.5 and provides two core plugins for cloud-native workflow execution:
- Executor Plugin: Dynamically provisions elastic compute instances on VolcEngine Cloud and Huawei Cloud per job. Instances are automatically terminated after job completion, with costs billed hourly based on each provider’s pricing.
- Storage Plugin: Integrates with the object storage services of both clouds to automatically download input data before job execution and upload output results afterward—eliminating manual data transfer.
Together, these plugins enable seamless, cost-efficient, and fully automated execution of Snakemake workflows in hybrid or multi-cloud environments.
