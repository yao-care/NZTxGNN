---
layout: default
title: Mepolizumab
parent: Model Prediction Only (L5)
nav_order: 285
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "MEPOLIZUMAB"
predicted_indications: ["thrombocytopenia due to immune destruction", "primary release disorder of platelets", "pseudo-von Willebrand disease", "autoimmune thrombocytopenic", "Glanzmann thrombasthenia"]
description: "Mepolizumab: predicted new indication Thrombocytopenia due to immune destruction (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Mepolizumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Mepolizumab: Thrombocytopenia due to immune destruction
{: .text-alpha }

## One-Sentence Summary

Mepolizumab is an anti-IL-5 antibody, with eosinophilic pneumonia and pulmonary eosinophilia as its original indications.
The TxGNN model predicts it may be effective for **thrombocytopenia due to immune destruction**,
but support is thin: **0 clinical trials** and **1 publication** (a case report) have been compiled.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Thrombocytopenia due to immune destruction |
| TxGNN Prediction Score | 0.9966 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for mepolizumab: "Mepolizumab is an IL-5 antagonist (IgG1 kappa). IL-5 is the major cytokine responsible for the growth and differentiation, recruitment, activation, and survival of eosinophils. Mepolizumab binds to IL-5 with a dissociation constant of 100 pM, inhibiting the bioactivity of IL-5 by blocking its binding to the alpha chain of the IL-5 receptor complex expressed on the eosinophil cell surface." ([DailyMed: Nucala (mepolizumab) prescribing information, GlaxoSmithKline LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fefb887c-e4ac-431e-8893-e9d1a5a63fea), label version 2025-08-06; accessed 2026-11-19.) Based on known information, mepolizumab is an anti-IL-5 monoclonal antibody that depletes eosinophils, and its use in eosinophil-driven conditions is established. Mechanistically, it could be relevant to immune thrombocytopenia only in a narrow setting.

The link between the original and new indications is indirect. The only supporting publication describes a steroid-resistant hypereosinophilic immune disorder, with a mixed thrombotic microangiopathy, treated with mepolizumab alongside other therapy. The cytopenia appeared to improve as the eosinophilia was controlled. Any benefit would therefore be secondary to correcting eosinophil-driven immune dysregulation, not a direct effect on antibody-mediated platelet destruction.

Classic immune thrombocytopenia is not eosinophil-mediated, so the mechanistic rationale is weak outside hypereosinophilic settings. The high TxGNN score reflects a computational prediction only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [28648630](https://pubmed.ncbi.nlm.nih.gov/28648630/) | 2018 | Case report | Blood Cells, Molecules & Diseases | Steroid-resistant hypereosinophilic immune disorder resolved with mepolizumab, with concurrent improvement of a mixed thrombotic microangiopathy |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2606836 | Nucala | Mepolizumab | Inj 100 mg prefilled pen | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-mepolizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mepolizumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following 100-mg subcutaneous administration in the upper arm of adult and adolescent subjects with asthma, the bioavailability of mepolizumab was estimated to be approximately 80%. Following repeat subcutaneous administration once every 4 weeks, there was approximately a 2-fold accumulation at steady state." |
| Distribution | "The population central volume of distribution of mepolizumab in adult subjects with asthma is estimated to be 3.6 L for a 70-kg individual." |
| Elimination | "Following subcutaneous administration of mepolizumab in adult subjects with asthma, the mean terminal half-life (t 1/2 ) ranged from 16 to 22 days. The population apparent systemic clearance of mepolizumab in adult and adolescent subjects with asthma is estimated to be 0.28 L/day for a 70-kg individual." |
| Metabolism | "Mepolizumab is a humanized IgG1 monoclonal antibody that is degraded by the proteolytic enzymes widely distributed in the body and not restricted to hepatic tissue." |

Source: [DailyMed: Nucala (mepolizumab) prescribing information, GlaxoSmithKline LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fefb887c-e4ac-431e-8893-e9d1a5a63fea), label version 2025-08-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mepolizumab-1 -->

<!-- review:begin nz-lsmpc-20261225-mepolizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nucala, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Severe eosinophilic asthma
> NUCALA is indicated as an add-on treatment for severe eosinophilic asthma in patients aged 12 years and over (see Section 5.1 Pharmacodynamic properties).

Source: [Nucala — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nucalainj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2606836; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-mepolizumab-1 -->

## Safety Considerations

Please refer to the package insert for safety information. No drug interaction records were found in the data compiled for this report.

## Other Predicted Indications (For Reference)

| Rank | Predicted Indication | TxGNN Score | Evidence Level | Assessment |
|---|---|---|---|---|
| 2 | Primary release disorder of platelets | 0.9961 | L5 | Only a review of hypereosinophilic syndrome is linked; no plausible IL-5 pathway to platelet secretion defects |
| 3 | Pseudo-von Willebrand disease | 0.9944 | L5 | Caused by GP1BA gain-of-function variants; no mechanistic link, no literature |
| 4 | Autoimmune thrombocytopenic | 0.9933 | L5 | Overlaps with the top-ranked entry; should be consolidated with it |
| 5 | Glanzmann thrombasthenia | 0.9928 | L5 | Integrin αIIbβ3 defect; likely a false positive from network proximity |

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a single case report in a hypereosinophilic setting and a computational score. There are no registered trials, and the mechanism does not fit classic immune thrombocytopenia.

<!-- review:begin nz-lic-20261031-mepolizumab-1 -->

> **Review correction (2026-10-31)**: Originally stated: "There are no registered trials, and the mechanism does not fit classic immune thrombocytopenia. The only New Zealand licence is cancelled, so there is no marketed product to build on." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-mepolizumab-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which are currently missing and block safety screening
- Mechanism of action data from DrugBank
- Targeted literature review on anti-IL-5 therapy in eosinophil-associated immune cytopenias
- Clarification of whether any eosinophil-driven subset of immune thrombocytopenia exists to justify a trial
- Confirmation of current New Zealand availability

<!-- review:begin nz-lic-20261106-mepolizumab-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirmation of current New Zealand availability, given the cancelled licence" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mepolizumab-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, so there is no marketed product to build on" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licence" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Nucala (mepolizumab) prescribing information, GlaxoSmithKline LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fefb887c-e4ac-431e-8893-e9d1a5a63fea) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Nucala (mepolizumab) prescribing information, GlaxoSmithKline LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fefb887c-e4ac-431e-8893-e9d1a5a63fea) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nucala added as a quotation | Added a sourced section | [Nucala — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/nucalainj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

