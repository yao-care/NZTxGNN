---
layout: default
title: Bleomycin
parent: Model Prediction Only (L5)
nav_order: 68
evidence_level: L5
indication_count: 5
monitor_inn: "bleomycin"
predicted_indications: ["cauda equina neoplasm", "adult astrocytic tumour", "primary pulmonary lymphoma", "pulmonary blastoma", "well-differentiated fetal adenocarcinoma of the lung"]
last_modified_at: 2026-11-19
description: "Bleomycin: predicted new indication cauda equina neoplasm (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Bleomycin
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

## Bleomycin: DNA-strand-scission cytotoxic glycopeptide antibiotic → cauda equina neoplasm
{: .text-alpha }

## One-Sentence Summary

Bleomycin is a cytotoxic anticancer antibiotic used mainly in lymphomas and other cancers.
The TxGNN model predicts it may be effective for **cauda equina neoplasm**, with a score of 0.9930.
This prediction currently has **no clinical trials** and **one publication** (a retrospective cohort on CNS germinoma that does not study this disease), so the evidence is model-based only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | cauda equina neoplasm |
| TxGNN Prediction Score | 0.9930 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for bleomycin: "Although the exact mechanism of action of bleomycin is unknown, available evidence indicates that the main mode of action is the inhibition of DNA synthesis with some evidence of lesser inhibition of RNA and protein synthesis. Bleomycin is known to cause single, and to a lesser extent, double-stranded breaks in DNA." ([DailyMed: Bleomycin (bleomycin sulfate) prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=640602f9-a7df-46f0-a9b1-19c471008bee), label version 2026-04-17; accessed 2026-11-19.) Bleomycin is generally known as a DNA-damaging cytotoxic agent that causes strand breaks, so activity against tumour cells is plausible in principle.

The one retrieved paper (PMID 9440744, 1998) describes radiation therapy for relapsed CNS germinoma after a chemotherapy regimen that included bleomycin. It does not show that bleomycin works in tumours of the cauda equina. The high score is a computational prediction only. Poor penetration of bleomycin into the central nervous system is a major barrier to this use.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [9440744](https://pubmed.ncbi.nlm.nih.gov/9440744/) | 1998 | Cohort (retrospective) | Journal of Clinical Oncology | Radiation therapy as salvage for CNS germinoma that relapsed after primary chemotherapy (carboplatin, etoposide, bleomycin). It does not address cauda equina neoplasm directly. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204215 | Baxter | Bleomycin sulphate | Inj 1,000 iu for ECP | Yes |
| 2343207 | DBL Bleomycin Sulfate | Bleomycin sulphate | Inj 15,000 iu, vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (DNA-damaging glycopeptide antibiotic) |
| Myelosuppression Risk | Low (bleomycin is known to be relatively marrow-sparing) |
| Emetogenicity Classification | Low |
| Monitoring Items | Lung function and chest imaging (pulmonary toxicity), skin, liver and renal function, CBC |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-bleomycin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for bleomycin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Bleomycin is rapidly absorbed following either intramuscular, subcutaneous, intraperitoneal, or intrapleural administration reaching peak plasma concentrations in 30 to 60 minutes." |
| Distribution | "Bleomycin is widely distributed throughout the body with a mean volume of distribution of 17.5 L/m 2 in patients following a 15 units/m 2 intravenous bolus dose. Protein binding of bleomycin has not been studied." |
| Metabolism | "Bleomycin is inactivated by a cytosolic cysteine proteinase enzyme, bleomycin hydrolase. The enzyme is widely distributed in normal tissues with the exception of the skin and lungs, both targets of bleomycin toxicity." |
| Excretion | "The primary route of elimination is via the kidneys. About 65% of the administered intravenous dose is excreted in urine within 24 hours." |

Source: [DailyMed: bleomycin prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e629ba5a-4e08-4249-9551-af6dbd98a7e4), label version 2022-08-25; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-bleomycin-1 -->

## Safety Considerations

- **Drug Interactions**: 205 interactions are recorded. The listed examples include levofloxacin (minor) and several others with unclassified severity, such as pantoprazole, palonosetron, aprepitant, morphine, omeprazole, vancomycin, prednisone, hydrocortisone and ondansetron.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No clinical trial or publication directly studies bleomycin in cauda equina neoplasm. The score is a model prediction only, and limited CNS penetration together with known pulmonary toxicity argue against advancing without further data.

**To proceed, the following is needed:**
- Studies or case series of bleomycin in spinal or cauda equina tumours, including intrathecal or local delivery
- Mechanism of action data
- Package insert warnings and contraindications from Medsafe
- A safety monitoring plan, especially for pulmonary toxicity

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Bleomycin (bleomycin sulfate) prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=640602f9-a7df-46f0-a9b1-19c471008bee) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: bleomycin prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e629ba5a-4e08-4249-9551-af6dbd98a7e4) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

