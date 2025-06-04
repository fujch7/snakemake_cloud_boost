
### 1. 主分支说明

| 分支名 | 说明 |
|--------|------|
| `master` | 稳定生产版本，仅合并经审查通过的功能 |
| `feature/*` | 功能开发分支，由开发者个人维护 |
| `bugfix/*` | 非紧急 bug 修复 |

### 2. 开发流程（示例）

```bash
# 如果是第一次clone本仓库从步骤1开始，否则跳到步骤4
# 1. 克隆仓库（使用 SSH 地址）
git clone git@gitlab.magigene.com:fujch/snakemake_cloud_boost.git

# 2. 进入项目目录
cd snakemake_pipeline_metagenome

# 3. 配置用户名和邮箱（如未全局配置过）
git config user.name "你的名字"
git config user.email "你的邮箱"
git remote add origin git@gitlab.magigene.com:fujch/snakemake_cloud_boost.git

# 4. 基于最新 develop 分支拉出新功能分支
git checkout master
git pull
git checkout -b feature/my-feat

# 5. 编写代码 + 测试
# ...

# 6. 提交并推送分支
git add .
git commit -m "feat: 添加一个...功能"
git push origin feature/my-feat
```

### 3. 相关生信分析流程

- [宏基因组（二代）](https://gitlab.magigene.com/fujch/snakemake_pipeline_metagenome "宏基因组（二代）")
- [宏基因组（二代）binning](https://gitlab.magigene.com/fujch/snakemake_pipeline_binnning "宏基因组（二代）binning")
- [DNA宏病毒组（二代）](https://gitlab.magigene.com/fujch/snakemake_pipeline_dna_virome "DNA宏病毒组（二代）")
- [RNA宏病毒组（二代）](https://gitlab.magigene.com/fujch/snakemake_pipeline_rna_virome "RNA宏病毒组（二代）")

