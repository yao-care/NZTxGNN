---
layout: default
title: Docusate
parent: Model Prediction Only (L5)
nav_order: 161
drugbank_id: DB11089
evidence_level: L5
indication_count: 2
monitor_inn: "Docusate"
predicted_indications: ["Plummer-Vinson syndrome", "vitamin B12- and folate-independent constitutional megaloblastic anemia"]
last_modified_at: 2026-11-24
description: "Docusate: predicted new indication Plummer-Vinson syndrome (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Docusate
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

## Docusate: stool-softener surfactant → Plummer-Vinson syndrome
{: .text-alpha }

## One-Sentence Summary

Docusate is a surfactant stool softener marketed in New Zealand under the brand name Coloxyl.
The TxGNN model predicts it may be relevant to **Plummer-Vinson syndrome**, with a score of **0.9918**.
There are currently **no clinical trials and no publications** supporting this direction, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Plummer-Vinson syndrome |
| TxGNN Prediction Score | 0.9918 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of docusate as: Surfactant laxative ([ChEMBL CHEMBL1477036 (docusate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1477036), CC BY-SA 3.0; accessed 2026-11-20.) Docusate is an anionic surfactant that softens stool by letting water and fats penetrate the stool mass. It has no known pharmacological action on iron absorption, esophageal web formation or blood cell production.

The high score most likely reflects the model's network proximity to anaemia-related conditions linked to docusate. Plummer-Vinson syndrome is characterised by iron deficiency anaemia, difficulty swallowing and esophageal webs. Those anaemia links probably come from combination iron or folic acid products that contain docusate to counter iron-induced constipation. They do not show an effect of docusate itself on anaemia.

For these reasons, no mechanistic rationale for this indication can be verified. The score should be treated as a model-derived signal, not as a therapeutic one.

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

- **Drug Interactions** (4 recorded):
  - Lactulose: Moderate
  - Mineral oil: Moderate
  - Phenolphthalein: Moderate
  - Linaclotide: Minor

  Most of these are other laxatives, so combined use may add to the laxative effect.

Please refer to the package insert for any further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No trial or publication studies docusate in Plummer-Vinson syndrome. Docusate has no plausible pharmacological link to iron deficiency or esophageal webs. The high score is most likely an artifact of anaemia-related associations from combination products.

**To proceed, the following is needed:**
- Mechanism of action data for docusate
- Any clinical or literature evidence that directly studies Plummer-Vinson syndrome
- Package insert warnings and contraindications from Medsafe

<!-- review:begin nz-lic-20261106-docusate-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Package insert warnings and contraindications from Medsafe / Clarification of the local licence status, since the data compiled for this report show conflicting counts of valid and cancelled licences" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-docusate-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of the local licence status, since the data compiled for this report show conflicting counts of valid and cancelled licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1477036 (docusate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1477036) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

