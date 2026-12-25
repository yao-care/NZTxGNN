---
layout: default
title: Domperidone
parent: Model Prediction Only (L5)
nav_order: 163
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
description: "Domperidone: predicted new indication Nephrogenic syndrome of inappropriate antidiuresis (evidence level L5). Approved use: Not stated in the New Zealand licence record (the clinical-use descri…"
monitor_inn: "DOMPERIDONE"
predicted_indications: ["nephrogenic syndrome of inappropriate antidiuresis"]
---

# Domperidone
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

## Domperidone: From Gastrointestinal Symptom Management to Nephrogenic Syndrome of Inappropriate Antidiuresis
{: .text-alpha }

## One-Sentence Summary

Domperidone is a peripheral dopamine D2/D3 receptor antagonist, used to manage dyspepsia, heartburn, epigastric pain, nausea and vomiting.
The TxGNN model predicts it may be effective for **nephrogenic syndrome of inappropriate antidiuresis (NSIAD)**,
but there are currently **0 clinical trials** and **0 publications** supporting this direction. The prediction rests on the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not stated in the New Zealand licence record (the clinical-use description lists dyspepsia, heartburn, epigastric pain, nausea and vomiting) |
| Predicted New Indication | Nephrogenic syndrome of inappropriate antidiuresis |
| TxGNN Prediction Score | 0.9908 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of domperidone as: Dopamine D2 receptor antagonist ([ChEMBL CHEMBL219916 (domperidone): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL219916), CC BY-SA 3.0; accessed 2026-11-20.) Pharmacology records show that domperidone acts on the dopamine D2 receptor (DRD2) and D3 receptor (DRD3). It is used for upper gastrointestinal symptoms such as dyspepsia, nausea and vomiting.

NSIAD is caused by activating mutations of the vasopressin V2 receptor (AVPR2), or less commonly by GNAS-related signalling changes. Dopamine D2 antagonism has no established direct link to V2 receptor activity or renal water handling. Any connection, such as dopamine-vasopressin interactions in the collecting duct or off-target effects, would be speculative and would need independent validation.

The high score (0.9908) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, for example shared associations with water balance or hyponatraemia-related phenotypes, not biological evidence. The original and new indications are therefore not clearly related, and this prediction should be treated as a hypothesis only.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2631903 | Domperidone Viatris | Domperidone | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-domperidone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Domperidone Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Adults and adolescents ≥ 12 years of age and weighing ≥ 35kg
> Symptomatic treatment of the dyspeptic symptom complex that may be associated with delayed gastric emptying such as epigastric sense of fullness, abdominal distension or swelling, or epigastric pain or discomfort.

Source: [Domperidone Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/domperidoneviatristab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2631903; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-domperidone-1 -->

## Safety Considerations

- **Contraindications suggested by the knowledge graph** (from drug-disease relationships in the TxGNN knowledge graph, not from label text): long QT syndrome, familial long QT syndrome, torsades de pointes, liver disease, gallbladder disease. These point mainly to cardiac rhythm (QT prolongation) and hepatic concerns.
- **Drug Interactions**: The data compiled lists pharmacological targets only (dopamine D2 receptor and D3 receptor), with no specific drug-drug interactions identified.

Please refer to the package insert for full safety information, as label warnings and contraindications were not available.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has only a model score behind it: no clinical trials, no literature and no documented mechanistic link between D2/D3 antagonism and NSIAD.

<!-- review:begin nz-lic-20261031-domperidone-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction has only a model score behind it: no clinical trials, no literature and no documented mechanistic link between D2/D3 antagonism and NSIAD. The only New Zealand licence is cancelled, and the knowledge graph flags QT-related contraindications that would matter in a patient group with electrolyte disturbance." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-domperidone-1 -->

**To proceed, the following is needed:**
- Mechanistic evidence linking dopamine D2/D3 antagonism to vasopressin V2 receptor signalling or renal water handling
- Preclinical or literature support for the NSIAD indication
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Detailed mechanism of action data from DrugBank
- Assessment of QT-prolongation risk and electrolyte monitoring in the target population

<!-- review:begin nz-lic-20261031-domperidone-2 -->

> **Review correction (2026-10-31)**: Originally stated: "Assessment of QT-prolongation risk and electrolyte monitoring in the target population / Confirmation of product availability and route compatibility in New Zealand, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-domperidone-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and the knowledge graph flags QT-related contraindications that would matter in a patient group w" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "Confirmation of product availability and route compatibility in New Zealand, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL219916 (domperidone): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL219916) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Domperidone Viatris added as a quotation | Added a sourced section | [Domperidone Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/domperidoneviatristab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

