---
layout: default
title: Perhexiline Maleate
parent: Model Prediction Only (L5)
nav_order: 417
evidence_level: L5
indication_count: 1
drugbank_id: DB01074
monitor_inn: "Perhexiline"
predicted_indications: ["migraine disorder"]
last_modified_at: 2026-12-22
description: "Perhexiline Maleate: predicted new indication Migraine disorder (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Perhexiline Maleate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Perhexiline Maleate: Migraine disorder
{: .text-alpha }

## One-Sentence Summary

Perhexiline maleate is a metabolic modulator that is currently marketed in New Zealand as a single-ingredient tablet.
The TxGNN model predicts it may be effective for **migraine disorder**, but the data compiled for this report contain **no clinical trials and no publications** supporting this direction.

<!-- review:begin nz-lang-20270101-perhexiline_maleate-1 -->

> **Review correction (2027-01-01)**: Originally stated: "The TxGNN model predicts it may be effective for **偏頭痛 (migraine disorder)**, but the data compiled for this report contain **no clinical trials and no publications** supporting this direction." Corrected: the text contained wording in another language, introduced when the report was generated. Only the wording was changed; the facts, the model prediction, the evidence level and the decision are unchanged. Source: [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn).

<!-- review:end nz-lang-20270101-perhexiline_maleate-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Migraine disorder |
| TxGNN Prediction Score | 0.9904 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of perhexiline maleate as: Carnitine O-palmitoyltransferase 1, muscle isoform inhibitor; Carnitine palmitoyltransferase 2 inhibitor; Serine/threonine-protein kinase mTOR inhibitor ([ChEMBL CHEMBL1334033 (perhexiline maleate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1334033), CC BY-SA 3.0; accessed 2026-12-21.) Based on general pharmacological knowledge, perhexiline inhibits carnitine palmitoyltransferase (CPT-1/CPT-2), shifting cellular energy metabolism from fatty acid oxidation toward glucose oxidation. It is also described as having calcium-channel-modulating properties.

A link to migraine can be hypothesised through impaired mitochondrial and energy metabolism, which has been proposed as part of migraine pathophysiology, and through calcium-channel modulation. These ideas are speculative. No study in the compiled data tests perhexiline in migraine, and the prediction cannot be cross-checked against established pharmacology because the mechanism field is incomplete. The high score of 0.9904 reflects the model's output only and is not evidence of clinical benefit.

The drug's safety profile also weighs against use in migraine without strong efficacy evidence. Perhexiline has a narrow therapeutic index, known risks of liver toxicity and peripheral neuropathy, and metabolism that depends on CYP2D6 genetic variation. These concerns are hard to justify in a chronic, non-life-threatening condition.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 352713 | Pexsig | Perhexiline maleate | Tab 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-perhexiline_maleate-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Pexsig, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> To reduce the frequency of moderate to severe attacks of angina pectoris due to coronary artery disease in patients who have not responded to other conventional therapy or in whom such therapy may be contraindicated.
> Note: Because of the serious nature of potential side effects, perhexiline maleate should be reserved for use in patients with intractable angina who are refractory or intolerant to other agents and are not suitable candidates for coronary bypass surgery.

Source: [Pexsig — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/pexsigtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 352713; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-perhexiline_maleate-1 -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials or publications for migraine. Perhexiline's narrow therapeutic index and its liver and nerve toxicity risks make further consideration difficult without direct supporting evidence.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which are currently missing
- Verified mechanism of action data, for example from DrugBank
- Preclinical or clinical evidence that perhexiline is effective in migraine
- A risk-benefit assessment covering liver toxicity, neuropathy and CYP2D6 variability, including whether drug-level monitoring would be feasible

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1334033 (perhexiline maleate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1334033) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Pexsig added as a quotation | Added a sourced section | [Pexsig — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/pexsigtab.pdf) |
| 2027-01-01 | The TxGNN model predicts it may be effective for **偏頭痛 (migraine disorder)**, but the data compiled for this report contain **no clinical trials and no publications** supporting this direction. | Corrected | [本站語言設定 NZTxGNN/docs/_config.yml 的 lang（頁面正文一律用這個語言）](https://github.com/yao-care/NZTxGNN/blob/main/docs/_config.yml); [正文語言判定程式（母 repo yao-care/txgnn 的 .claude/report_lang.py，2027-01-01 起由各站 gate 執行）](https://github.com/yao-care/txgnn) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

