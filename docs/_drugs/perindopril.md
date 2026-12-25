---
layout: default
title: Perindopril
parent: Model Prediction Only (L5)
nav_order: 358
evidence_level: L5
indication_count: 4
last_modified_at: 2026-12-01
monitor_inn: "PERINDOPRIL"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension owing to lung disease and/or hypoxia", "pulmonary hypertension with unclear multifactorial mechanism", "Braddock syndrome"]
description: "Perindopril: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Perindopril
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Perindopril: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Perindopril is an ACE inhibitor originally used to treat hypertension.
The TxGNN model predicts it may be effective for **malignant hypertensive renal disease**,
but there are currently **0 clinical trials** and only **1 publication** (not drug-specific), so the support is essentially a computational prediction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9977 |
| Evidence Level | L5 (by the pre-assigned rating; no clinical trials, and the only publication is not about perindopril) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for perindopril: "Perindopril erbumine is a pro-drug for perindoprilat, which inhibits ACE in human subjects and animals. The mechanism through which perindoprilat lowers blood pressure is believed to be primarily inhibition of ACE activity." ([DailyMed: perindopril erbumine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=87768fbf-7c63-47da-8925-0316f343d6ef), label version 2024-03-13; accessed 2026-12-01.) Based on known information, perindopril belongs to the ACE inhibitor class. Its efficacy in hypertension is established, and mechanistically it may be applicable to malignant hypertensive renal disease.

Blocking the renin-angiotensin system (RAS) is biologically plausible in malignant hypertension with kidney involvement, where RAS activation drives vascular injury. ACE inhibitors are also used for renal protection in other settings.

However, the very high TxGNN score mostly reflects how close this condition is to the already-approved hypertension indication, not new evidence. The only publication retrieved concerns the function of a solitary kidney after nephrectomy for renal cancer, which is not a study of perindopril in this condition.

Other predicted indications are weaker still:
- **Pulmonary hypertension owing to lung disease and/or hypoxia** (score 0.9975): only preclinical rat studies (e.g., PMID 11282121 and 10602319) give indirect support. No clinical trials were found.
- **Pulmonary hypertension with unclear multifactorial mechanism** (0.9975) and **Braddock syndrome** (0.9966): no trials or literature, and the mechanistic link is weak or cannot be established.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [36382821](https://pubmed.ncbi.nlm.nih.gov/36382821/) | 2022 | Other | Urologiia | Discusses loss of renal function after nephrectomy for renal cancer; not specific to perindopril or malignant hypertensive renal disease |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2726513 | Coversyl 10 | Perindopril | Tab 10 mg | Yes |
| 2603942 | Coversyl | Perindopril | Tab 2 mg | Yes |
| 2726491 | Coversyl 2.5 | Perindopril | Tab 2.5 mg | Yes |
| 2603950 | Coversyl | Perindopril | Tab 4 mg | Yes |
| 2726505 | Coversyl 5 | Perindopril | Tab 5 mg | Yes |
| 2643316 | Coversyl | Perindopril | Tab 8 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-perindopril-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Coversyl, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Coversyl is indicated for:
> • the treatment of hypertension;
> • the treatment of heart failure. In such patients it is recommended that Coversyl be given with a diuretic and/or digoxin under close medical supervision. (The safety and efficacy of Coversyl has not been demonstrated for New York Heart Association Category IV patients); and
> • patients with established coronary artery disease (see section 5.1 - Pharmacodynamic properties) who are stable on concomitant therapy and have no heart failure to reduce the risk of non-fatal myocardial infarction or cardiac arrest.

Source: [Coversyl — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/CoversylPerindoprilErbumineTab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2603942; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-perindopril-1 -->

## Safety Considerations

- **Contraindication-related conditions (knowledge graph, not label text)**: The knowledge graph links perindopril with these conditions, which warrant caution: kidney disease, liver disease, gallbladder disease, pyoureter, renal artery obstruction, hypotensive disorder, angioedema (including acquired, hereditary, non-histaminic and RAAS-blocker-induced forms), neutropenia, agranulocytosis, connective tissue disease, bone disease and cartilage disease.
- **Drug Interactions**: 100 interactions were identified in total. Major-level examples include **potassium citrate** and **potassium bicarbonate** (risk of hyperkalaemia is typical for this class). Moderate-level examples include corticosteroids (hydrocortisone, dexamethasone, betamethasone, triamcinolone, budesonide), antidiabetic drugs (metformin, alogliptin, saxagliptin, canagliflozin, dapagliflozin, empagliflozin, chlorpropamide), acetylsalicylic acid, morphine, bupropion, dronabinol, and bowel-preparation products (picosulfuric acid, polyethylene glycol with electrolytes).
- **Case reports**: ACE-inhibitor-triggered angioedema, including a late-onset postoperative case in a patient taking perindopril (PMID 37678466), is a recognised airway risk.

Package insert warnings and contraindications were not available for this report; please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is mechanistically plausible but rests on a computational score alone. There are no clinical trials, the single retrieved publication is not about perindopril. Safety signals (renal function decline in renal artery stenosis, angioedema) add further caution.

<!-- review:begin nz-lic-20261106-perindopril-1 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no clinical trials, the single retrieved publication is not about perindopril, and the drug is marketed in New Zealand with 3 valid licences of 3." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-perindopril-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications (from Medsafe)
- Mechanism of action data (from DrugBank)
- A targeted literature search for ACE inhibitors in malignant hypertension with renal involvement
- A renal safety monitoring plan for patients with renovascular disease or a solitary kidney

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "and the drug is marketed in New Zealand with 3 valid licences of 3" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: perindopril erbumine prescribing information, Aurobindo Pharma Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=87768fbf-7c63-47da-8925-0316f343d6ef) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Coversyl added as a quotation | Added a sourced section | [Coversyl — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/CoversylPerindoprilErbumineTab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

