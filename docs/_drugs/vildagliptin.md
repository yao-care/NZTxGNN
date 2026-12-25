---
layout: default
title: Vildagliptin
parent: Model Prediction Only (L5)
nav_order: 480
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "VILDAGLIPTIN"
predicted_indications: ["classic stiff person syndrome", "focal stiff limb syndrome", "thiamine-responsive dysfunction syndrome", "opsismodysplasia", "drug-induced localized lipodystrophy", "centrifugal lipodystrophy", "pressure-induced localized lipoatrophy", "idiopathic localized lipodystrophy", "pancreatic agenesis"]
description: "Vildagliptin: predicted new indication Classic stiff person syndrome (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Vildagliptin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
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

## Vildagliptin: Classic stiff person syndrome
{: .text-alpha }

## One-Sentence Summary

Vildagliptin is an oral diabetes medicine, originally used to treat type 2 diabetes mellitus.
The TxGNN model predicts it may be effective for **classic stiff person syndrome**, but the data compiled for this report contain **0 clinical trials** and **0 publications** supporting this prediction, so it rests on the computational score alone.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Classic stiff person syndrome |
| TxGNN Prediction Score | 0.9988 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of vildagliptin as: Dipeptidyl peptidase IV inhibitor ([ChEMBL CHEMBL142703 (vildagliptin): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL142703), CC BY-SA 3.0; accessed 2026-11-20.) Vildagliptin is generally known as a DPP-4 (dipeptidyl peptidase-4) inhibitor. Pharmacology records list DPP4, DPP8, DPP9 and TRPV4 as its targets. Blocking DPP-4 raises incretin hormones (GLP-1 and GIP), which supports insulin secretion and lowers glucagon in type 2 diabetes.

Stiff person syndrome is a rare neurological disorder, usually autoimmune, involving GABAergic signalling and anti-GAD antibodies. No plausible DPP-4 pathway to this condition is evident from the supplied data. The prediction is therefore not backed by a mechanistic link. The same score appears for the related condition "focal stiff limb syndrome", which suggests the model is inferring from a shared disease ontology rather than from drug-specific biology. The high score should be read as a hypothesis-generating signal only.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2455161 | Galvus | Vildagliptin | Tab 50 mg | Yes |
| 2554828 | Galvumet | Vildagliptin with metformin hydrochloride | Tab 50 mg with 1,000 mg metformin hydrochloride | Yes |
| 2554801 | Galvumet | Vildagliptin with metformin hydrochloride | Tab 50 mg with 850 mg metformin hydrochloride | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-vildagliptin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Galvus, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Galvus is indicated as an adjunct to diet and exercise to improve glycaemic control in patients with type 2 diabetes mellitus.
>  as monotherapy.

Source: [Galvus — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/g/galvustab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2455161; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-vildagliptin-1 -->

## Safety Considerations

- **Drug Interactions (pharmacology records):** Four target-level records were found, with no graded drug-drug interactions. The targets are dipeptidyl peptidase 4 (DPP4), dipeptidyl peptidase 8 (DPP8), dipeptidyl peptidase 9 (DPP9) and TRPV4.

Please refer to the package insert for warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score but no trials, no literature and no identifiable mechanistic link to stiff person syndrome. Evidence is L5, which does not justify further investment at this stage.

**To proceed, the following is needed:**
- Mechanism of action data and a plausible biological rationale linking DPP-4 inhibition to stiff person syndrome
- Any preclinical or clinical evidence in stiff person syndrome
- Package insert warnings and contraindications for safety screening

<!-- review:begin nz-lic-20261031-vildagliptin-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Package insert warnings and contraindications for safety screening / Clarification of the regulatory position, since the only New Zealand licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-vildagliptin-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Clarification of the regulatory position, since the only New Zealand licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Currently, detailed mechanism of action data is not available in the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL142703 (vildagliptin): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL142703) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Galvus added as a quotation | Added a sourced section | [Galvus — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/g/galvustab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

