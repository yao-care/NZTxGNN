---
layout: default
title: Cyclizine Lactate
parent: Model Prediction Only (L5)
nav_order: 141
evidence_level: L5
indication_count: 7
drugbank_id: DB01176
monitor_inn: "Cyclizine"
predicted_indications: ["allergic urticaria", "nasal cavity disease", "cold urticaria", "rosacea conjunctivitis", "headache disorder", "trigeminal autonomic cephalalgia", "recalcitrant atopic dermatitis"]
last_modified_at: 2026-12-23
description: "Cyclizine Lactate: predicted new indication Allergic urticaria (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Cyclizine Lactate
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

## Cyclizine Lactate: Allergic urticaria
{: .text-alpha }

## One-Sentence Summary

Cyclizine lactate is a first-generation piperazine H1-receptor antagonist.
The TxGNN model predicts it may be effective for **allergic urticaria**, with a score of 0.9998.
However, **no clinical trials and no publications** were found for this specific prediction, so it currently rests on class pharmacology and the model score alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Allergic urticaria |
| TxGNN Prediction Score | 0.9998 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Authorizations | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of cyclizine lactate as: Histamine H1 receptor antagonist ([ChEMBL CHEMBL1200497 (cyclizine lactate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200497), CC BY-SA 3.0; accessed 2026-12-22.) The reasoning below is therefore based on its drug class, not on drug-specific evidence.

Cyclizine is a first-generation piperazine H1-receptor antagonist. Allergic urticaria is largely driven by histamine released from mast cells, and H1 blockade is the standard pharmacological approach to this type of condition. This makes the model's prediction biologically plausible at the class level.

There are important caveats. The compiled data contain no cyclizine-specific studies in urticaria. First-generation antihistamines also cause sedation and anticholinergic effects, so second-generation agents are generally preferred for chronic or recurrent urticaria. The TxGNN score is very high, but it is a computational ranking and not proof of clinical benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- review:begin nz-lic-20261106-cyclizine_lactate-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Cyclizine Lactate has **no registered authorizations** in New Zealand. No license records, dosage forms, or approved indication texts were returned by the TFDA/Medsafe query." Removed: leftover template text about Taiwan's TFDA, which does not apply to this New Zealand page. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-cyclizine_lactate-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2231220 | Nausicalm | Cyclizine hydrochloride | Tab 50 mg | Yes |
| 2595877 | Hameln | Cyclizine lactate | Inj 50 mg per ml, 1 ml ampoule | Yes |
| 2696290 | Cyclizine lactate Medsurge | Cyclizine lactate | Inj 50 mg per ml, 1 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is biologically plausible because cyclizine is an H1 antagonist, but no trials or publications address allergic urticaria. The evidence level is therefore L5 (model prediction only). Safety label data and mechanism-of-action data are also missing, so the candidate cannot yet move to safety screening.

**To proceed, the following is needed:**
- The Medsafe package insert, to obtain warnings and contraindications.
- Detailed mechanism-of-action data for cyclizine.
- A literature and trial search specific to cyclizine in urticaria, including comparison with second-generation antihistamines.
- An assessment of whether the sedative and anticholinergic burden of a first-generation agent is acceptable for this use.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Cyclizine Lactate has **no registered authorizations** in New Zealand. No license records, dosage forms, or approved indication texts were r" | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The TFDA package insert query reported 1 result but content was not parsed into the evidence pack — remediation is required before any safet" | No longer present after the report was regenerated (2026-12-22: Report regenerated on 2026-12-22; the original sentence is no longer on the page.; was: Corrected) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "**[Blocking — DG001]** Retrieve and parse the TFDA/Medsafe package insert PDF to extract warnings, contraindications, and approved indicatio" | No longer present after the report was regenerated (2026-12-22: Report regenerated on 2026-12-22; the original sentence is no longer on the page.; was: Corrected) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-21 | "Detailed mechanism of action data is also not available in the current pack (DrugBank ID was not resolved, and MOA is marked as a data gap)" replaced with a sourced mechanism-of-action statement | No longer present after the report was regenerated (2026-12-22: Report regenerated on 2026-12-22; the original sentence is no longer on the page.; was: Statement that mechanism-of-action data were not available replaced with a sourced excerpt) | [ChEMBL CHEMBL1200497 (cyclizine lactate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200497) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

