---
layout: default
title: Rivaroxaban
parent: Model Prediction Only (L5)
nav_order: 409
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
description: "Rivaroxaban: predicted new indication Rheumatoid arthritis (evidence level L5). Approved use: Not stated in the licence records compiled for this report (rivaroxab…"
monitor_inn: "RIVAROXABAN"
predicted_indications: ["rheumatoid arthritis", "gout", "HIV infectious disease", "brachydactyly-syndactyly syndrome"]
---

# Rivaroxaban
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

## Rivaroxaban: From Anticoagulation (Thromboembolic Disease) to Rheumatoid Arthritis
{: .text-alpha }

## One-Sentence Summary

Rivaroxaban is an oral Factor Xa inhibitor anticoagulant. The drug's established use is in preventing and treating thromboembolic disease.
The TxGNN model predicts it may be effective for **rheumatoid arthritis**, but there are **0 clinical trials** and only **4 publications** (reviews, a cohort study and a case report), none showing disease-modifying benefit in this condition.
The prediction rests on model output alone (**evidence level L5**).

<!-- review:begin nz-lic-20261106-rivaroxaban-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The licence records compiled for this report do not list an approved indication text, and the drug's established use is in preventing and treating thromboembolic disease." Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rivaroxaban-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not stated in the licence records compiled for this report (rivaroxaban is a Factor Xa inhibitor anticoagulant) |
| Predicted New Indication | Rheumatoid arthritis |
| TxGNN Prediction Score | 0.9957 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for rivaroxaban: "XARELTO is a selective inhibitor of FXa. It does not require a cofactor (such as Anti-thrombin III) for activity. Rivaroxaban inhibits free FXa and prothrombinase activity. Rivaroxaban has no direct effect on platelet aggregation, but indirectly inhibits platelet aggregation induced by thrombin." ([DailyMed: Xarelto (rivaroxaban) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10db92f9-2300-4a80-836b-673e1ae91610), label version 2026-09-10; accessed 2026-11-19.) Rivaroxaban is known as a direct Factor Xa inhibitor, so it reduces thrombin generation and clot formation. This general pharmacology is background knowledge, not something the compiled data confirms.

The link to rheumatoid arthritis (RA) is indirect. Autoimmune disease is associated with a thrombo-inflammatory state, with increased thrombin generation and crosstalk between coagulation and inflammation. Patients with RA also have a higher risk of venous thromboembolism. Rivaroxaban could address the thrombotic component of this picture, but not RA disease activity itself.

None of the retrieved literature shows disease-modifying efficacy in RA. The very high TxGNN score (0.9957) is a network-based prediction without clinical support. It should not be read as evidence of efficacy.

Other predictions in the data (gout, HIV infection, brachydactyly-syndactyly syndrome) are weaker or are safety questions rather than repurposing opportunities. They are not evaluated further here.

## Clinical Trial Evidence

Currently no related clinical trials registered for rheumatoid arthritis.

<!-- review:begin nz-ct-20261224-rivaroxaban-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name rivaroxaban and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| HIV infectious disease | [NCT00786422](https://clinicaltrials.gov/study/NCT00786422) | Phase 2 | Completed | 25 | 2009-05 | 2011-06 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-rivaroxaban-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [33141212](https://pubmed.ncbi.nlm.nih.gov/33141212/) | 2020 | Review | JAMA | Review of lower extremity venous thromboembolism diagnosis and treatment; not specific to RA |
| [34175144](https://pubmed.ncbi.nlm.nih.gov/34175144/) | 2021 | Review | La Revue de médecine interne | Thrombin generation assay for assessing hypercoagulability in autoimmune disease |
| [29621248](https://pubmed.ncbi.nlm.nih.gov/29621248/) | 2018 | Cohort | PLoS One | Adherence to rivaroxaban versus apixaban in non-valvular atrial fibrillation; not an RA study |
| [41918541](https://pubmed.ncbi.nlm.nih.gov/41918541/) | 2026 | Case report | Cureus | Recurrent embolic events despite anticoagulation in an 88-year-old woman with RA taking oral steroids and with chronic kidney disease |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2545152 | Xarelto | Rivaroxaban | Tab 10 mg | Yes |
| 2425920 | Xarelto | Rivaroxaban | Tab 15 mg | Yes |
| 2425947 | Xarelto | Rivaroxaban | Tab 20 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-rivaroxaban-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for rivaroxaban. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The absolute bioavailability of rivaroxaban is dose-dependent. For the 2.5 mg and 10 mg dose, it is estimated to be 80% to 100% and is not affected by food." |
| Distribution | "Protein binding of rivaroxaban in human plasma is approximately 92% to 95%, with albumin being the main binding component. The steady-state volume of distribution in healthy subjects is approximately 50 L." |
| Metabolism | "Approximately 51% of an orally administered [ 14 C]-rivaroxaban dose was recovered as inactive metabolites in urine (30%) and feces (21%). Oxidative degradation catalyzed by CYP3A4/5 and CYP2J2 and hydrolysis are the major sites of biotransformation." |
| Excretion | "In a Phase 1 study, following the administration of [ 14 C]-rivaroxaban, approximately one-third (36%) was recovered as unchanged drug in the urine and 7% was recovered as unchanged drug in feces. Unchanged drug is excreted into urine, mainly via active tubular secretion and to a lesser extent via glomerular filtration (approximate 5:1 ratio)." |

Source: [DailyMed: rivaroxaban prescribing information, Alembic Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e62f23c6-89f2-4179-95dc-5732401b3f93), label version 2026-04-15; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-rivaroxaban-1 -->

<!-- review:begin nz-lsmpc-20261225-rivaroxaban-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Xarelto, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> XARELTO is indicated for
> • Prevention of venous thromboembolism (VTE) in adult patients undergoing elective hip or knee replacement surgery.

Source: [Xarelto — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/x/Xareltotab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2425920; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-rivaroxaban-1 -->

## Safety Considerations

- **Disease associations from the knowledge graph (not label text)**: The TxGNN knowledge graph links rivaroxaban to contraindication-type relationships with liver failure, liver disease, kidney disease, gallbladder disease, pyoureter and blood coagulation disease. These need verification against the official product information.
- **Drug Interactions**: 100 interactions were identified. Examples of **Major** interactions include acetylsalicylic acid (aspirin), cobicistat, deferasirox, ibritumomab tiuxetan and tositumomab (I-131). **Moderate** interactions include aprepitant, dexamethasone, cimetidine, clarithromycin, miconazole and clotrimazole.
- **Bleeding risk with CYP3A4/P-gp inhibitors**: Literature in the compiled data notes that ritonavir- or cobicistat-boosted regimens can raise rivaroxaban exposure and bleeding risk.
- **Relevance to RA**: Patients with RA often take corticosteroids and NSAIDs, so the dexamethasone and aspirin interactions would be practical concerns.

Please also refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has the highest model score but no clinical trials and no literature showing disease-modifying benefit in RA (evidence level L5). Rivaroxaban would address only the thrombotic component, not RA activity. The drug is marketed in New Zealand and bleeding-related interactions with common RA co-medications add safety concerns.

<!-- review:begin nz-lic-20261106-rivaroxaban-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The drug is marketed in New Zealand with all three licences valid, and bleeding-related interactions with common RA co-medications add safety concerns." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rivaroxaban-2 -->

**To proceed, the following is needed:**
- Mechanism of action data and a clearer mechanistic rationale for any effect on RA inflammation
- Preclinical or early-phase clinical evidence in RA, for example thromboprophylaxis or thrombo-inflammatory biomarker studies
- Package insert warnings and contraindications from Medsafe
- A review of current New Zealand availability
- A bleeding-risk assessment for RA patients using corticosteroids, NSAIDs or aspirin

<!-- review:begin nz-lic-20261106-rivaroxaban-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Package insert warnings and contraindications from Medsafe, and the approved indications from the licence records / A review of current New Zealand availability, where all 3 licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-rivaroxaban-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "he licence records compiled for this report do not list an approved indication text, and t" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "with all three licences valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and the approved indications from the licence records , where all 3 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Xarelto (rivaroxaban) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10db92f9-2300-4a80-836b-673e1ae91610) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: rivaroxaban prescribing information, Alembic Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e62f23c6-89f2-4179-95dc-5732401b3f93) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Xarelto added as a quotation | Added a sourced section | [Xarelto — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/x/Xareltotab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

