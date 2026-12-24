---
layout: default
title: Pibrentasvir
parent: Model Prediction Only (L5)
nav_order: 365
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Pibrentasvir: predicted new indication Hepatitis B virus infection (evidence level L5). Approved use: Chronic hepatitis C virus infection"
monitor_inn: "pibrentasvir"
predicted_indications: ["hepatitis B virus infection", "HIV infectious disease", "hepatitis E virus infection", "hepatitis A virus infection", "hepatitis, viral, animal", "Omsk hemorrhagic fever", "Kyasanur forest disease", "simian immunodeficiency virus infection", "feline acquired immunodeficiency syndrome", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter"]
---

# Pibrentasvir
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

## Pibrentasvir: From Chronic Hepatitis C to Hepatitis B Virus Infection
{: .text-alpha }

## One-Sentence Summary

Pibrentasvir is an HCV NS5A inhibitor, originally used to treat chronic hepatitis C virus infection.
The TxGNN model predicts it may be effective for **hepatitis B virus infection**, but **no clinical trials** and **no HBV-specific publications** support this direction.
The prediction is a model output only, and the available evidence points to a network-proximity artifact rather than a real mechanism.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Chronic hepatitis C virus infection (the license record in the data compiled for this report has no approved indication text) |
| Predicted New Indication | Hepatitis B virus infection |
| TxGNN Prediction Score | 0.9984 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of pibrentasvir as: Nonstructural protein 5A inhibitor ([ChEMBL CHEMBL3545123 (pibrentasvir): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL3545123), CC BY-SA 3.0; accessed 2026-11-20.) Based on known information, pibrentasvir is an HCV NS5A inhibitor, used as a partner drug in the glecaprevir/pibrentasvir combination (Maviret). Its efficacy in hepatitis C is well established.

The mechanistic case for hepatitis B is weak. HBV is a DNA virus that replicates through reverse transcription and has no NS5A homolog, so an NS5A inhibitor has no plausible direct target. The very high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases such as "hepatitis B" and "hepatitis C", not biological evidence. All the literature retrieved concerns HCV, not HBV. HBV reactivation is a known safety concern during HCV direct-acting antiviral therapy in coinfected patients, which is the opposite of an efficacy signal.

The other nine predictions (for example HIV, hepatitis E, hepatitis A, Omsk hemorrhagic fever, Kyasanur forest disease) share the same problem: no supporting mechanism and no disease-specific evidence. The HIV-related trials are HCV studies in HIV/HCV-coinfected people and do not test any anti-HIV effect.

## Clinical Trial Evidence

Currently no related clinical trials registered for hepatitis B virus infection.

<!-- review:begin nz-ct-20261224-pibrentasvir-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name pibrentasvir and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| HIV infectious disease | [NCT03222583](https://clinicaltrials.gov/study/NCT03222583) | Phase 3 | Completed | 546 | 2017-10-04 | 2019-02-15 |
| HIV infectious disease | [NCT03235349](https://clinicaltrials.gov/study/NCT03235349) | Phase 3 | Completed | 160 | 2017-09-29 | 2019-02-25 |
| HIV infectious disease | [NCT02634008](https://clinicaltrials.gov/study/NCT02634008) | Phase 3 | Completed | 83 | 2016-06 | 2021-04-30 |
| HIV infectious disease | [NCT04042740](https://clinicaltrials.gov/study/NCT04042740) | Phase 2 | Completed | 45 | 2019-11-20 | 2023-08-22 |
| HIV infectious disease | [NCT07040319](https://clinicaltrials.gov/study/NCT07040319) | Phase 1/2 | Recruiting | 30 | 2026-06-25 | 2028-03-03 |
| hepatitis A virus infection | [NCT03781726](https://clinicaltrials.gov/study/NCT03781726) | Phase 4 | Completed | 30 | 2019-04-10 | 2021-12-31 |
| hepatitis A virus infection | [NCT03855917](https://clinicaltrials.gov/study/NCT03855917) | Phase 4 | Recruiting | 30 | 2020-02-11 | 2029-07-31 |
| hepatitis A virus infection | [NCT02441283](https://clinicaltrials.gov/study/NCT02441283) | Phase 2/3 | Completed | 384 | 2015-06-22 | 2019-10-15 |
| hepatitis A virus infection | [NCT03117569](https://clinicaltrials.gov/study/NCT03117569) | Phase 3 | Completed | 380 | 2017-08-21 | 2018-12-19 |
| hepatitis A virus infection | [NCT03089944](https://clinicaltrials.gov/study/NCT03089944) | Phase 3 | Completed | 343 | 2017-04-28 | 2019-11-08 |
| hepatitis A virus infection | [NCT04903626](https://clinicaltrials.gov/study/NCT04903626) | Phase 3 | Completed | 286 | 2021-08-24 | 2024-09-17 |
| hepatitis A virus infection | [NCT03212521](https://clinicaltrials.gov/study/NCT03212521) | Phase 3 | Completed | 230 | 2017-08-07 | 2018-08-13 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-pibrentasvir-1 -->

## Literature Evidence

The publications linked to this prediction all address HCV or general viral hepatitis. None reports pibrentasvir activity against HBV.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31981264](https://pubmed.ncbi.nlm.nih.gov/31981264/) | 2020 | Cohort | Journal of Viral Hepatitis | Real-world study of glecaprevir/pibrentasvir in 108 Taiwanese HCV patients with CKD stage 4 or 5 (HCV outcomes) |
| [30982721](https://pubmed.ncbi.nlm.nih.gov/30982721/) | 2019 | Review | Lancet Gastroenterol Hepatol | HCV infection in children and adolescents; direct-acting antivirals have transformed HCV treatment |
| [35579223](https://pubmed.ncbi.nlm.nih.gov/35579223/) | 2022 | Review | Eur J Gen Pract | Practical overview of HCV diagnosis and treatment |
| [34092970](https://pubmed.ncbi.nlm.nih.gov/34092970/) | 2021 | Review | World J Gastroenterol | Pediatric HBV and HCV management; HBV treatment remains far from curative |
| [31041789](https://pubmed.ncbi.nlm.nih.gov/31041789/) | 2019 | Review | Semin Liver Dis | Retreatment of HCV patients after direct-acting antiviral failure |
| [31114957](https://pubmed.ncbi.nlm.nih.gov/31114957/) | 2019 | Review | Clin Pharmacokinet | Pharmacokinetic and pharmacodynamic considerations of HCV therapies |
| [29369303](https://pubmed.ncbi.nlm.nih.gov/29369303/) | 2018 | Review | AIDS Rev | Conference report on viral hepatitis treatment, including pangenotypic HCV regimens |
| [42127258](https://pubmed.ncbi.nlm.nih.gov/42127258/) | 2026 | Review | Top Antivir Med | CROI 2026 summary of viral hepatitis advances; no pibrentasvir activity against HBV reported |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2552019 | Maviret | Glecaprevir with pibrentasvir | Tab 100 mg with pibrentasvir 40 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information. No drug interaction records were found in the data compiled for this report, and no knowledge-graph contraindications were listed.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a high model score. HBV reactivation during HCV antiviral therapy is a safety concern, not a sign of benefit.

<!-- review:begin nz-lic-20261031-pibrentasvir-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction rests only on a high model score. There is no plausible mechanism, no HBV trials, no HBV literature, and the only New Zealand authorization is cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-pibrentasvir-1 -->

**To proceed, the following is needed:**
- Mechanism of action data and any in vitro evidence of pibrentasvir activity against HBV
- Package insert warnings and contraindications, in particular the HBV reactivation warning

<!-- review:begin nz-lic-20261031-pibrentasvir-2 -->

> **Review correction (2026-10-31)**: Originally stated: "Package insert warnings and contraindications, in particular the HBV reactivation warning / Evidence of an active New Zealand regulatory pathway, since the only authorization is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-pibrentasvir-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "There is no plausible mechanism, no HBV trials, no HBV literature, and the only New Zealand authorization is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "Evidence of an active New Zealand regulatory pathway, since the only authorization is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL3545123 (pibrentasvir): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL3545123) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

