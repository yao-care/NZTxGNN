---
layout: default
title: Docusate Sodium
parent: Model Prediction Only (L5)
nav_order: 181
evidence_level: L5
indication_count: 2
drugbank_id: DB11089
monitor_inn: "Docusate"
predicted_indications: ["Plummer-Vinson syndrome", "vitamin B12- and folate-independent constitutional megaloblastic anemia"]
last_modified_at: 2026-12-22
description: "Docusate Sodium: predicted new indication Plummer-Vinson syndrome (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Docusate Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Docusate Sodium: Plummer-Vinson syndrome
{: .text-alpha }

## One-Sentence Summary

Docusate sodium is a surfactant-type stool softener marketed in New Zealand as single-ingredient tablets and in a combination with sennosides.
The TxGNN model predicts it may be relevant to **Plummer-Vinson syndrome**, but **no clinical trials and no publications** were found to support this direction.
The prediction rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Plummer-Vinson syndrome |
| TxGNN Prediction Score | 0.9918 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Authorizations | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of docusate sodium as: Surfactant laxative ([ChEMBL CHEMBL1477036 (docusate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1477036), CC BY-SA 3.0; accessed 2026-12-21.) Docusate sodium is generally known as an anionic surfactant that lets water and fats penetrate stool, which softens it. This is general pharmacological knowledge and was not confirmed by the data compiled for this report.

Plummer-Vinson syndrome is a rare condition that combines iron-deficiency anaemia, difficulty swallowing (dysphagia) and oesophageal webs. No mechanistic link between a stool softener and this condition could be established from the available data. The model's score reflects a statistical pattern only, and the biological rationale remains unexplained. The link should be treated as a hypothesis, not as evidence of benefit.

For reference, the second-ranked prediction in the data is a constitutional megaloblastic anaemia that is independent of vitamin B12 and folate (score 0.9915). It also has no supporting trials or publications.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 252859 | Coloxyl | Docusate sodium | Tab 120 mg | Yes |
| 252832 | Coloxyl | Docusate sodium | Tab 50 mg | Yes |
| 2712172 | Solax | Docusate sodium with sennosides | Tab 50 mg with sennosides 8 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score. No clinical trials or publications address Plummer-Vinson syndrome, no mechanism links the drug to the condition, and safety data have not been retrieved. The evidence level is therefore L5.

**To proceed, the following is needed:**
- Download and review the Medsafe package insert for warnings and contraindications
- Mechanism of action data (e.g. from DrugBank)
- A plausible biological rationale linking docusate to Plummer-Vinson syndrome, and a literature search for any direct studies
- Clarification of the approved indication text, which is not recorded in the local licence data

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1477036 (docusate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1477036) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

