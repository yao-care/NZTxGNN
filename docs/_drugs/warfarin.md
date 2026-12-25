---
layout: default
title: Warfarin
parent: Model Prediction Only (L5)
nav_order: 484
drugbank_id: DB00682
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
monitor_inn: "Warfarin"
predicted_indications: ["heparin cofactor 2 deficiency", "factor 5 excess with spontaneous thrombosis", "antithrombin deficiency type 2", "thrombophilia", "rheumatoid arthritis", "breast fibrocystic disease", "benign mammary dysplasia"]
description: "Warfarin: predicted new indication Heparin cofactor 2 deficiency (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Warfarin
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

## Warfarin: Heparin cofactor 2 deficiency
{: .text-alpha }

## One-Sentence Summary

Warfarin is a vitamin K antagonist anticoagulant, originally used for pulmonary embolism, thrombotic disease and intracranial embolism.
The TxGNN model predicts it may be effective for **heparin cofactor 2 deficiency**, but the support is thin: **0 clinical trials** and **3 publications**, all case or family reports.
This is essentially an extension of warfarin's existing use in thrombosis, not a new therapeutic concept.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Heparin cofactor 2 deficiency |
| TxGNN Prediction Score | 0.9987 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for warfarin: "Warfarin acts by inhibiting the synthesis of vitamin K-dependent clotting factors, which include Factors II, VII, IX, and X, and the anticoagulant proteins C and S. Vitamin K is an essential cofactor for the post ribosomal synthesis of the vitamin K-dependent clotting factors. Vitamin K promotes the biosynthesis of γ-carboxyglutamic acid residues in the proteins that are essential for biological activity." ([DailyMed: Jantoven (warfarin sodium) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19a69a72-ac5d-45d5-a94d-a5aaecbe4730), label version 2026-10-28; accessed 2026-11-19.) Pharmacology data indicate that warfarin inhibits vitamin K epoxide reductase (VKORC1), which reduces the vitamin K-dependent clotting factors (II, VII, IX and X). This makes it a standard long-term anticoagulant.

Heparin cofactor II deficiency is an inherited thrombophilia that predisposes patients to thrombosis. Long-term anticoagulation is therefore a plausible way to prevent clots, which is why the model links it to warfarin's existing thrombotic-disease indications.

The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The available publications are case reports of thrombosis in affected patients, some of whom received warfarin. They do not show that warfarin changes outcomes in this condition.

**Other predictions reviewed (none stronger):**

| Predicted Indication | Score | Evidence Level | Assessment |
|------|------|------|------|
| Factor 5 excess with spontaneous thrombosis | 0.9984 | L5 | No trials or literature; prediction only |
| Antithrombin deficiency type 2 | 0.9984 | L5 | One case report; overlaps with existing thrombotic use |
| Thrombophilia | 0.9975 | L3 | One Phase 3 trial (status unknown) plus mostly reviews; already standard use, not true repurposing |
| Rheumatoid arthritis | 0.9921 | L4 | Trials use warfarin only as an interaction probe; no efficacy rationale |
| Breast fibrocystic disease | 0.9920 | L5 | Score appears to be a danazol-interaction artifact |
| Benign mammary dysplasia | 0.9910 | L5 | Prediction only; no plausible mechanism |

## Clinical Trial Evidence

Currently no related clinical trials registered for heparin cofactor 2 deficiency.

For the closest related prediction, thrombophilia, one trial exists:

<!-- review:begin nz-lic-20261106-warfarin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The drug is marketed, with 6 valid licences out of 6, and no approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-warfarin-1 -->

<!-- review:begin nz-lic-20261106-warfarin-3 -->

> **Review correction (2026-11-06)**: Originally stated: "A sixth licence (210609, Marevan Tab 5 mg) is also cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-warfarin-3 -->

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00895505](https://clinicaltrials.gov/study/NCT00895505) | Phase 3 | Unknown | 300 | D-dimer-guided duration of oral anticoagulation after unprovoked deep vein thrombosis; tests a duration strategy, no results available |

<!-- review:begin nz-ct-20261224-warfarin-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name warfarin and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| rheumatoid arthritis | [NCT05392127](https://clinicaltrials.gov/study/NCT05392127) | Phase 1 | Completed | 24 | 2022-07-15 | 2022-08-18 |
| rheumatoid arthritis | [NCT04246762](https://clinicaltrials.gov/study/NCT04246762) | Phase 1 | Completed | 17 | 2021-11-16 | 2022-10-26 |
| rheumatoid arthritis | [NCT01311622](https://clinicaltrials.gov/study/NCT01311622) | Phase 1 | Completed | 15 | 2011-03 | 2011-05 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 3 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-warfarin-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [2214444](https://pubmed.ncbi.nlm.nih.gov/2214444/) | 1990 | Case report | Kyobu Geka | Right ventricular thrombosis in a 14-year-old with familial heparin cofactor II deficiency |
| [2033902](https://pubmed.ncbi.nlm.nih.gov/2033902/) | 1991 | Case report | Nihon Kyobu Shikkan Gakkai Zasshi | Woman with congenital antithrombin deficiency and pulmonary infarction; treated with warfarin for 7 years, then switched to heparin |
| [11570053](https://pubmed.ncbi.nlm.nih.gov/11570053/) | 2001 | Case report (family study) | Journal of UOEH | Family with multiple thromboses, including onset in infancy; warfarin started in one child who later had a recurrence |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 210587 | Marevan | Warfarin sodium | Tab 1 mg | Yes |
| 2586967 | Coumadin | Warfarin sodium | Tab 1 mg | Yes |
| 2586975 | Coumadin | Warfarin sodium | Tab 2 mg | Yes |
| 210595 | Marevan | Warfarin sodium | Tab 3 mg | Yes |
| 210609 | Marevan | Warfarin sodium | Tab 5 mg | Yes |
| 2586983 | Coumadin | Warfarin sodium | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-warfarin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for warfarin (listed in the United States as warfarin sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Warfarin is essentially completely absorbed after oral administration, with peak concentration generally attained within the first 4 hours." |
| Distribution | "Warfarin distributes into a relatively small apparent volume of distribution of about 0.14 L/kg. A distribution phase lasting 6 to 12 hours is distinguishable after rapid intravenous or oral administration of an aqueous solution." |
| Metabolism | "The elimination of warfarin is almost entirely by metabolism. Warfarin is stereoselectively metabolized by hepatic cytochrome P-450 (CYP450) microsomal enzymes to inactive hydroxylated metabolites (predominant route) and by reductases to reduced metabolites (warfarin alcohols) with minimal anticoagulant activity." |
| Excretion | "The terminal half-life of warfarin after a single dose is approximately 1 week; however, the effective half-life ranges from 20 to 60 hours, with a mean of about 40 hours. The clearance of R-warfarin is generally half that of S-warfarin, thus as the volumes of distribution are similar, the half-life of R-warfarin is longer than that of S-warfarin." |

Source: [DailyMed: warfarin sodium prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=388bfa49-f4f7-412a-80ff-d09442489e2b), label version 2022-04-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-warfarin-1 -->

<!-- review:begin nz-lsmpc-20261225-warfarin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Marevan, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Coronary occlusion; deep vein thrombosis; pulmonary embolism; peripheral vascular thromboembolic states; mesenteric and retinal thromboembolism.
> In emergencies, such as the conditions listed above, anticoagulant therapy should be initiated with heparin and MAREVAN together. Where there is less urgency, as in patients disposed to or at special risk of thromboembolism, anticoagulant therapy may be initiated with MAREVAN alone. Appropriate indications include predisposition to thromboembolism following surgery and chronic embolic pulmonary hypertensive disease.

Source: [Marevan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Marevantab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 210587; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-warfarin-1 -->

## Safety Considerations

The package insert warnings and contraindications could not be retrieved, so please refer to the package insert for safety information.

The following comes from drug-disease contraindication links in the knowledge graph, not from label text, and should be verified against the label:
- **Cardiovascular and metabolic:** hypertension, congestive heart failure, hyperlipidemia, hypothyroidism
- **Liver and biliary:** liver failure, liver disease, gallbladder disease, cholestasis
- **Kidney:** impaired renal function, nephrotic syndrome
- **Blood:** blood coagulation disease, anemia
- **Other:** psychotic and mental disorders, substance abuse/dependence, connective tissue and bone disease, chronic diarrheal disease

**Drug interaction data:** The only entry is the pharmacological target, VKORC1, which is warfarin's mechanism rather than an interaction with another drug. Literature in the data also notes interactions with leflunomide and danazol, and a rare complication, warfarin-induced skin necrosis, which is relevant in protein C/S deficiency.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
Evidence for heparin cofactor 2 deficiency is limited to three old case reports, with no trials. Warfarin is already used for thrombotic disease, so this is not a distinct repurposing opportunity.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications
- Mechanism of action data from DrugBank
- Controlled or cohort data on warfarin in inherited thrombophilias such as heparin cofactor II deficiency
- Consideration of newer anticoagulants (DOACs) as comparators, as discussed in the 2024 ISTH communication

<!-- review:begin nz-lic-20261106-warfarin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Controlled or cohort data on warfarin in inherited thrombophilias such as heparin cofactor II deficiency / Confirmation of which warfarin products are currently supplied in New Zealand, where all 6 licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-warfarin-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The drug is marketed, with 6 valid licences out of 6, and no approved indication text is available" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Confirmation of which warfarin products are currently supplied in New Zealand, where all 6 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "A sixth licence (210609, Marevan Tab 5 mg) is also cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Jantoven (warfarin sodium) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=19a69a72-ac5d-45d5-a94d-a5aaecbe4730) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: warfarin sodium prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=388bfa49-f4f7-412a-80ff-d09442489e2b) |
| 2026-12-24 | Registered trials for the predicted indications listed (3 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Marevan added as a quotation | Added a sourced section | [Marevan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Marevantab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

