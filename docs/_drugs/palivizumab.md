---
layout: default
title: Palivizumab
parent: Model Prediction Only (L5)
nav_order: 347
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "PALIVIZUMAB"
predicted_indications: ["benign neoplasm of tongue", "epiglottis neoplasm", "cervical neuroblastoma", "benign neoplasm of hypopharynx", "benign neoplasm of floor of mouth", "tumor of testis and paratestis", "cystic neoplasm", "schwannoma of jugular foramen", "mesenchymoma", "thyroglossal duct cyst"]
description: "Palivizumab: predicted new indication Benign neoplasm of tongue (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Palivizumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Palivizumab: Benign neoplasm of tongue
{: .text-alpha }

## One-Sentence Summary

Palivizumab is a monoclonal antibody originally used against **respiratory syncytial virus (RSV) infection**.
The TxGNN model predicts it may be effective for **benign neoplasm of tongue**, but **no clinical trials and no publications** currently support this prediction, which rests on a TxGNN model (deep learning) score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Benign neoplasm of tongue |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of palivizumab as: Fusion glycoprotein F0 inhibitor ([ChEMBL CHEMBL1201586 (palivizumab): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1201586), CC BY-SA 3.0; accessed 2026-11-20.) Palivizumab is known to be a humanized monoclonal antibody that targets the F protein of RSV, and its use in RSV infection is established.

The data compiled for this report did not identify a mechanistic link between this antibody and benign tongue neoplasms. The RSV F protein has no known role in this tumour type, and an antiviral neutralizing antibody would not be expected to act on it. The high score (0.9994) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The other top-ranked predictions show the same pattern. All ten, including epiglottis neoplasm, cervical neuroblastoma, benign neoplasm of hypopharynx, benign neoplasm of floor of mouth, tumour of testis and paratestis, cystic neoplasm, schwannoma of jugular foramen, mesenchymoma and thyroglossal duct cyst, scored 0.9994. None has a plausible mechanism, trials or literature. This clustering suggests a systematic model artifact rather than a genuine signal.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2621835 | Synagis | Palivizumab | Inj 100 mg per ml, 1 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-palivizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Synagis, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> SYNAGIS (palivizumab) is indicated for the prevention of serious lower respiratory tract disease caused by respiratory syncytial virus (RSV) in children at high risk of RSV disease.
> Safety and efficacy were established in children with bronchopulmonary dysplasia (BPD), infants with a history of prematurity (gestational age less than or equal to 35 weeks at birth) and children with haemodynamically significant congenital heart disease (CHD), see section 5.1 - Clinical Efficacy and Safety.

Source: [Synagis — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/synagisinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2621835; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-palivizumab-1 -->

## Safety Considerations

Please refer to the package insert for safety information.

No drug-drug interaction records were found, and no contraindicated diseases were identified in the knowledge graph. This reflects missing data rather than confirmed safety.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has only a model score behind it (Evidence Level L5).

<!-- review:begin nz-lic-20261031-palivizumab-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction has only a model score behind it (Evidence Level L5). The product's only licence has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-palivizumab-1 -->

**To proceed, the following is needed:**
- A credible biological rationale linking RSV F protein neutralization to the proposed tumour type, or preclinical data supporting one
- Mechanism of action data for palivizumab
- The Medsafe package insert, to review warnings and contraindications
- Confirmation of whether any palivizumab product is currently supplied in New Zealand
- Comparison with other predicted indications to check whether the model output is systematically biased toward head-and-neck tumours

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The product's only licence has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1201586 (palivizumab): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1201586) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Synagis added as a quotation | Added a sourced section | [Synagis — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/synagisinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

