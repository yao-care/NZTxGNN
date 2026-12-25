---
layout: default
title: Isotretinoin
parent: Model Prediction Only (L5)
nav_order: 247
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-19
monitor_inn: "ISOTRETINOIN"
predicted_indications: ["malignant hypertensive renal disease"]
description: "Isotretinoin: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Isotretinoin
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

## Isotretinoin: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

According to the source record, isotretinoin is listed as originally used for hypertensive disorders. That listing conflicts with its well-known clinical use, which is severe recalcitrant acne, so it is probably a data-mapping error.
The prediction rests only on a model score.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9901 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for isotretinoin: "The exact mechanism of action of Zenatane in the treatment of severe recalcitrant nodular acne in nonpregnant patients 12 years of age and older with multiple inflammatory nodules with a diameter of 5 mm or greater who are unresponsive to conventional therapy, including systemic antibiotics is unknown. Isotretinoin, a retinoid, inhibits sebaceous gland function and keratinization." ([DailyMed: Zenatane (isotretinoin) prescribing information, Dr. Reddy's Laboratories Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=27b3cf26-f22e-5b70-1c24-009933b7c6ee), label version 2026-09-20; accessed 2026-11-19.) Isotretinoin (13-cis-retinoic acid) is a retinoid that acts through retinoic acid receptors to regulate cell differentiation, proliferation, and apoptosis. Preclinical work has explored retinoids in relation to the renin-angiotensin system and vascular remodelling. This is speculative and has not been shown for malignant renovascular hypertension.

The listed original indications (hypertensive disorder, hypertension) do not match the known clinical use of isotretinoin, which is severe acne. This suggests a data-mapping problem in the source record. Until it is resolved, the apparent link between the "original" and the predicted indication cannot be relied on.

The high score (0.9901) is the only support. The two predictions are therefore not independent signals. Retinoic acid signalling has been studied preclinically in renal injury and fibrosis, but no direct link to malignant hypertensive nephropathy has been established.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2400286 | Oratane | Isotretinoin | Cap 10 mg | Yes |
| 2400278 | Oratane | Isotretinoin | Cap 20 mg | Yes |
| 2339161 | Oratane | Isotretinoin | Cap 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-isotretinoin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for isotretinoin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following ABSORICA Administration The ABSORICA mean T max was 6.4 hours under fed conditions and 2.9 hours under fasting conditions following administration of a single 40 mg dose." |
| Distribution | "Isotretinoin is more than 99.9% bound to plasma proteins, primarily albumin." |
| Elimination | "The mean elimination half-lives of isotretinoin and its 4-oxo-isotretinoin metabolite were: •18 hours and 38 hours, respectively, after a single oral ABSORICA 40 mg dose. •Approximately 24 hours and 38 hours, respectively, after a single oral ABSORICA LD 32 mg dose." |
| Metabolism | "Isotretinoin is primarily metabolized by CYP2C8, 2C9, 3A4, and 2B6 in vitro. Isotretinoin and its metabolites are further metabolized into conjugates." |
| Excretion | "Following oral administration of an 80 mg dose of radiolabeled-isotretinoin as a liquid suspension, the metabolites of isotretinoin were excreted in feces and urine in relatively equal amounts (total of 65% to 83%)." |

Source: [DailyMed: Absorica Ld (isotretinoin) prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3ef0cff8-19c1-4441-b780-fca6c7ee1615), label version 2026-08-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-isotretinoin-1 -->

<!-- review:begin nz-lsmpc-20261225-isotretinoin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Oratane, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Severe forms of nodulo-cystic acne which are resistant to therapy, particularly cystic acne and acne conglobata, especially when the lesions involve the trunk.
> 1&#124;Page

Source: [Oratane — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/oratanecap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2339161; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-isotretinoin-1 -->

## Safety Considerations

- **Known safety concerns**: Teratogenicity, dyslipidaemia, and hepatotoxicity are well-recognised concerns for isotretinoin. They are not documented in the data compiled for this report, so confirm them against the package insert.
- **Knowledge-graph contraindication signals** (these are graph associations, not label text): anxiety and neurotic disorders, dysthymic disorder, psychotic and other mental disorders, kidney disease, liver disease, gallbladder disease, pancreatitis, inflammatory bowel disease, osteoporosis, systemic lupus erythematosus, diabetes mellitus and diabetic ketoacidosis, angioedema (including hereditary forms), neutropenia and agranulocytosis, potassium deficiency, and hypotensive disorder.
- **Drug Interactions**: 98 interactions are recorded. Major-level interactions include:
  - Doxycycline
  - Minocycline
  - Tetracycline
  - Vitamin A

  Moderate-level interactions include:
  - Systemic corticosteroids (betamethasone, budesonide, dexamethasone, hydrocortisone, prednisolone, prednisone, triamcinolone)
  - Warfarin and dicoumarol
  - Naltrexone
  - Ethanol
  - Ivacaftor and lumacaftor
  - Nitisinone
  - Fostamatinib
  - Topical abametapir

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support is a model score, with no clinical trials, no literature, and no mechanistic annotation. The original-indication record conflicts with the drug's known use, and the safety profile is unfavourable for a chronic cardiovascular indication.

**To proceed, the following is needed:**
- Resolve the original-indication mapping error in the source record.
- Retrieve and review the Medsafe package insert for warnings and contraindications.
- Obtain detailed mechanism of action data (for example, from DrugBank).
- Run a systematic literature and trial search for retinoids in malignant or renovascular hypertension.
- Assess the benefit-risk balance given teratogenicity, lipid effects, hepatotoxicity, and the high number of interactions.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Zenatane (isotretinoin) prescribing information, Dr. Reddy's Laboratories Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=27b3cf26-f22e-5b70-1c24-009933b7c6ee) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Absorica Ld (isotretinoin) prescribing information, Sun Pharmaceutical Industries, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3ef0cff8-19c1-4441-b780-fca6c7ee1615) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Oratane added as a quotation | Added a sourced section | [Oratane — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/oratanecap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

