---
layout: default
title: Cyclizine
parent: Model Prediction Only (L5)
nav_order: 120
drugbank_id: DB01176
evidence_level: L5
indication_count: 7
monitor_inn: "Cyclizine"
predicted_indications: ["allergic urticaria", "nasal cavity disease", "cold urticaria", "rosacea conjunctivitis", "headache disorder", "trigeminal autonomic cephalalgia", "recalcitrant atopic dermatitis"]
last_modified_at: 2026-11-12
description: "Cyclizine: predicted new indication allergic urticaria (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Cyclizine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Cyclizine: first-generation H1 antihistamine → allergic urticaria
{: .text-alpha }

<!-- review:begin nz-lang-20270101-cyclizine-2 -->

> **Review correction (2027-01-01)**: Originally stated: "## Cyclizine: first-generation H1 antihistamine → 過敏性蕁麻疹 (allergic urticaria)" Corrected: the text contained wording in another language, introduced when the report was generated. Only the wording was changed; the facts, the model prediction, the evidence level and the decision are unchanged. Source: [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn).

<!-- review:end nz-lang-20270101-cyclizine-2 -->

## One-Sentence Summary

Cyclizine is a first-generation H1 antihistamine with antiemetic use. The TxGNN model predicts it may be useful for **allergic urticaria**, with a score of **0.9998**. Currently there are **no clinical trials** and **no publications** supporting this specific direction, so the prediction rests on model output and pharmacological plausibility alone.

<!-- review:begin nz-lang-20270101-cyclizine-3 -->

> **Review correction (2027-01-01)**: Originally stated: "Cyclizine is a first-generation H1 antihistamine with antiemetic use. The TxGNN model predicts it may be useful for **allergic urticaria (過敏性蕁麻疹)**, with a score of **0.9998**. Currently there are **no clinical trials** and **no publications** supporting this specific direction, so the prediction rests on model output and pharmacological plausibility alone." Corrected: the text contained wording in another language, introduced when the report was generated. Only the wording was changed; the facts, the model prediction, the evidence level and the decision are unchanged. Source: [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn).

<!-- review:end nz-lang-20270101-cyclizine-3 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | allergic urticaria |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

<!-- review:begin nz-lang-20270101-cyclizine-4 -->

> **Review correction (2027-01-01)**: Originally stated: "Predicted New Indication / allergic urticaria (過敏性蕁麻疹)" Corrected: the text contained wording in another language, introduced when the report was generated. Only the wording was changed; the facts, the model prediction, the evidence level and the decision are unchanged. Source: [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn).

<!-- review:end nz-lang-20270101-cyclizine-4 -->

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of cyclizine as: Histamine H1 receptor antagonist ([ChEMBL CHEMBL1200497 (cyclizine lactate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200497), CC BY-SA 3.0; accessed 2026-12-01.) Cyclizine is known pharmacologically as an H1 receptor ligand (target gene HRH1), and the pharmacology data describes its use for motion sickness and for nausea after surgery or radiotherapy.

Urticaria is driven largely by histamine release from mast cells, and H1 antihistamines are a standard drug class for it. Blocking the H1 receptor is therefore a biologically plausible route to symptom relief. This reasoning is a mechanistic inference only: no cyclizine-specific study in allergic urticaria was provided. Second-generation antihistamines are generally preferred in practice because they cause less sedation.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2231220 | Nausicalm | Cyclizine hydrochloride | Tab 50 mg | Yes |
| 2595877 | Hameln | Cyclizine lactate | Inj 50 mg per ml, 1 ml ampoule | Yes |
| 2696290 | Cyclizine lactate Medsurge | Cyclizine lactate | Inj 50 mg per ml, 1 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Contraindication-related conditions**: Conditions flagged as cautions for cyclizine in the compiled reference data (not taken from label text) include hypertension, epilepsy, kidney disease, liver disease, pancreatitis, gallbladder disease, adrenocortical insufficiency, hypothyroidism, peptic ulcer disease, inflammatory bowel disease, diabetes mellitus, benign prostatic hyperplasia, coronary artery disease, myocardial infarction, atherosclerosis, ocular hypertension, hemoglobinopathy and *Clostridium difficile* colitis.
- **Drug Interactions**: The interaction query returned one pharmacology entry, cyclizine acting at the H1 receptor (HRH1). No drug-drug interaction entries with severity levels were found.

Please refer to the package insert for label warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high (0.9998), and H1 blockade is mechanistically plausible for urticaria. However, no trial or publication studies cyclizine in allergic urticaria, so the evidence level is L5 and the prediction remains purely model-based.

**To proceed, the following is needed:**
- Clinical or observational evidence of cyclizine in allergic urticaria
- Mechanism of action data to support the mechanistic link
- Package insert warnings and contraindications from Medsafe for a safety screen
- A comparison against second-generation antihistamines, given the sedation burden of cyclizine

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-01 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1200497 (cyclizine lactate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200497) |
| 2027-01-01 | 過敏性蕁麻疹) (evidence level L5). In New Zealand: 3 Pharmac Schedule items" | Corrected | [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn) |
| 2027-01-01 | ## Cyclizine: first-generation H1 antihistamine → 過敏性蕁麻疹 (allergic urticaria) | Corrected | [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn) |
| 2027-01-01 | Cyclizine is a first-generation H1 antihistamine with antiemetic use. The TxGNN model predicts it may be useful for **allergic urticaria (過敏性蕁麻疹)**, with a score of **0.9998**. Currently there are **no clinical trials** and **no publications** supporting this specific direction, so the prediction rests on model output and pharmacological plausibility alone. | Corrected | [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn) |
| 2027-01-01 | Predicted New Indication / allergic urticaria (過敏性蕁麻疹) | Corrected | [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

