---
layout: default
title: Caffeine Citrate
parent: Model Prediction Only (L5)
nav_order: 90
evidence_level: L5
indication_count: 8
drugbank_id: DB00201
monitor_inn: "Caffeine"
predicted_indications: ["nasal cavity disease", "thrombotic disease", "papillary conjunctivitis", "neuralgia", "glossodynia", "coccygodynia", "trigeminal autonomic cephalalgia", "vein disease"]
last_modified_at: 2026-12-22
description: "Caffeine Citrate: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Caffeine Citrate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Caffeine Citrate: Nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

The TxGNN model predicts it may be relevant to **nasal cavity disease**, but **no clinical trials** and only **3 loosely related publications** were found, and none of them tests caffeine as a treatment for a nasal disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for caffeine citrate: "Caffeine is structurally related to other methylxanthines, theophylline, and theobromine. It is a bronchial smooth muscle relaxant, a CNS stimulant, a cardiac muscle stimulant, and a diuretic. Although the mechanism of action of caffeine in apnea of prematurity is not known, several mechanisms have been hypothesized." ([DailyMed: caffeine citrate prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=21489401-f2a7-47d3-897a-4b7efa04dd7a), label version 2024-04-08; accessed 2026-12-21.) Caffeine is generally known as an adenosine receptor antagonist, and it also activates bitter taste receptors (TAS2R).

Bitter taste receptors are expressed in human airway and sinonasal tissue, where they are linked to airway innate immune defence. This offers a plausible but speculative biological link to nasal disease.

The retrieved literature does not show any therapeutic benefit of caffeine in nasal conditions. The high TxGNN score is a computational prediction and is not supported by clinical evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [26272040](https://pubmed.ncbi.nlm.nih.gov/26272040/) | 2015 | Review | Pharmacology & Therapeutics | Bitter taste receptors are found in the nasal cavity, lungs and other tissues. The review covers their pharmacology and role in human airways, not caffeine treatment of nasal disease. |
| [35579146](https://pubmed.ncbi.nlm.nih.gov/35579146/) | 2022 | Preclinical formulation study | Current Drug Delivery | A nasal thermo-sensitive in situ gel delivers caffeine to improve cognition after sleep deprivation. It concerns the intranasal route, not treatment of a nasal disease. |
| [9751618](https://pubmed.ncbi.nlm.nih.gov/9751618/) | 1998 | Animal study | Cancer Research | Black tea and caffeine reduced lung tumours in rats exposed to a tobacco carcinogen. It is unrelated to the nasal cavity. |

None of these studies directly addresses nasal cavity disease.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 461253 | Biomed | Caffeine citrate | Oral liq 20 mg per ml (10 mg base per ml) | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The only available form is oral, and no intranasal or topical form is licensed.

## Safety Considerations

Please refer to the package insert for safety information. No warnings, contraindications or drug-interaction records were available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a high model score (0.9991). There are no clinical trials, and the retrieved literature does not study caffeine as a treatment for nasal disease. Caffeine's receptor pharmacology gives a speculative link at most.

**To proceed, the following is needed:**
- Direct preclinical or clinical studies of caffeine in a defined nasal condition, such as rhinosinusitis
- Mechanism-of-action data and confirmation of whether the bitter taste receptor pathway is relevant
- The Medsafe package insert, to complete the safety review of warnings and contraindications
- A route and formulation assessment, since the only licensed form is oral

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: caffeine citrate prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=21489401-f2a7-47d3-897a-4b7efa04dd7a) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

