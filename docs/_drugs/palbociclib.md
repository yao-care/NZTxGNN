---
layout: default
title: Palbociclib
parent: Model Prediction Only (L5)
nav_order: 345
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
description: "Palbociclib: predicted new indication Hyperthyroidism (evidence level L5). Approved use: Not stated in the licence data"
monitor_inn: "PALBOCICLIB"
predicted_indications: ["hyperthyroidism", "rheumatoid arthritis", "thrombotic disease", "resistance to thyroid hormone due to a mutation in thyroid hormone receptor beta"]
---

# Palbociclib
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

## Palbociclib: From Breast Cancer Treatment to Hyperthyroidism
{: .text-alpha }

## One-Sentence Summary

Palbociclib is a CDK4/6 inhibitor used in oncology. The top TxGNN prediction (hyperthyroidism) has no supporting evidence, so this report focuses on the best-supported candidate, **rheumatoid arthritis**. That candidate has **0 clinical trials** and **4 publications** (one case report, one cohort study, two preclinical studies), so the evidence is limited to early, indirect signals.

*Note: The original indication was not available in the New Zealand licence data compiled for this report. Palbociclib is a CDK4/6 inhibitor and, per the literature retrieved, is used for hormone receptor-positive, HER2-negative breast cancer.*

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not stated in the licence data; literature indicates HR+/HER2- breast cancer |
| Predicted New Indication | Rheumatoid arthritis (the top-ranked prediction, hyperthyroidism, has no evidence; see below) |
| TxGNN Prediction Score | 0.9936 (rheumatoid arthritis); 0.9944 for hyperthyroidism |
| Evidence Level | L5 (rheumatoid arthritis); L5 (hyperthyroidism) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold (rheumatoid arthritis is a research question only) |

### All Predicted Indications

| Rank | Predicted Indication | TxGNN Score | Evidence Level | Recommendation |
|------|------|------|------|------|
| 1 | Hyperthyroidism | 0.9944 | L5 | Hold |
| 2 | Rheumatoid arthritis | 0.9936 | L4 | Research question |
| 3 | Thrombotic disease | 0.9932 | L5 | Hold |
| 4 | Resistance to thyroid hormone (THR-beta mutation) | 0.9930 | L5 | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for palbociclib: "Palbociclib is an inhibitor of cyclin-dependent kinases (CDK) 4 and 6. Cyclin D1 and CDK4/6 are downstream of signaling pathways which lead to cellular proliferation. In vitro, palbociclib reduced cellular proliferation of estrogen receptor (ER)-positive breast cancer cell lines by blocking progression of the cell from G1 into S phase of the cell cycle." ([DailyMed: Ibrance (palbociclib) prescribing information, U.S. Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=89a142d5-7e61-48bf-9e77-e2cd124c4792), label version 2026-07-06; accessed 2026-11-19.) Palbociclib belongs to the CDK4/6 inhibitor class, and its efficacy in breast cancer relies on blocking cell-cycle progression.

For **rheumatoid arthritis**, there is a plausible but indirect biological rationale. CDK4/6 drives proliferation of synovial fibroblasts and immune cells. Preclinical work shows CDK6-dependent synovial hyperplasia in arthritic mice, and cell-cycle inhibition combined with cytokine blockade enhanced antiarthritic effects in animal models without increased immune suppression. A single case report describes improvement of rheumatoid arthritis in a breast cancer patient treated with palbociclib. These findings are anecdotal or preclinical and do not establish efficacy in patients.

For the other predictions, the data does not support a link:
- **Hyperthyroidism** and **thyroid hormone resistance**: no trials or literature, and no mechanism linking CDK4/6 inhibition to these conditions is supported. The scores are TxGNN model (deep learning) predictions only.
- **Thrombotic disease**: the literature reports thromboembolism as a possible *adverse event* of CDK4/6 inhibitors. This is a safety signal, not a therapeutic benefit, and it contradicts the high prediction score.

## Clinical Trial Evidence

Currently no related clinical trials registered for rheumatoid arthritis or any of the other predicted indications.

## Literature Evidence

Rheumatoid arthritis (the primary candidate):

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [33587021](https://pubmed.ncbi.nlm.nih.gov/33587021/) | 2021 | Case report | Modern Rheumatology Case Reports | A breast cancer patient with pre-existing rheumatoid arthritis showed improvement while on palbociclib. |
| [40504547](https://pubmed.ncbi.nlm.nih.gov/40504547/) | 2025 | Cohort | The Oncologist | Examines pre-existing and emerging immune-mediated diseases in breast cancer patients on CDK4/6 inhibitors plus endocrine therapy; specific findings could not be assessed from the available text. |
| [25165034](https://pubmed.ncbi.nlm.nih.gov/25165034/) | 2016 | Preclinical (animal) | Annals of the Rheumatic Diseases | CDK inhibition combined with cytokine blockade enhanced antiarthritic effects without increasing immune suppression in animal models. |
| [39940918](https://pubmed.ncbi.nlm.nih.gov/39940918/) | 2025 | Preclinical | International Journal of Molecular Sciences | Synovial hyperplasia in arthritic mice and TNF-α-induced synovial fibroblast proliferation are CDK6-dependent and CDK4-independent. |

Thrombotic disease (safety-related literature; most relevant items):

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [36794339](https://pubmed.ncbi.nlm.nih.gov/36794339/) | 2023 | Pharmacovigilance and systematic review | Expert Opinion on Drug Safety | Investigates the association between CDK4/6 inhibitors and thrombosis. |
| [39123221](https://pubmed.ncbi.nlm.nih.gov/39123221/) | 2024 | Pharmacovigilance (FAERS) | BMC Pharmacology & Toxicology | Compares adverse event profiles of palbociclib, abemaciclib and ribociclib. |
| [35300061](https://pubmed.ncbi.nlm.nih.gov/35300061/) | 2022 | Cohort | Cancer Management and Research | Real-world thromboembolic events with ribociclib in metastatic breast cancer. |

These describe thrombosis as a risk, not a therapeutic effect. No literature was available for hyperthyroidism or thyroid hormone resistance.

<!-- review:begin nz-lic-20261106-palbociclib-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All three authorizations are valid; the drug is currently marketed, according to the data compiled for this report." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-palbociclib-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2709066 | Palbociclib Pfizer | Palbociclib | Tab 100 mg | Yes |
| 2709074 | Palbociclib Pfizer | Palbociclib | Tab 125 mg | Yes |
| 2709058 | Palbociclib Pfizer | Palbociclib | Tab 75 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-palbociclib-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Palbociclib Pfizer, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> PALBOCICLIB PFIZER is indicated for the treatment of hormone receptor (HR) positive, human epidermal growth factor receptor 2 (HER2)-negative locally advanced or metastatic breast cancer:
> • in combination with an aromatase inhibitor;
> • in combination with fulvestrant in women who have received prior endocrine therapy.

Source: [Palbociclib Pfizer — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PalbociclibPfizerTab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2709058; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-palbociclib-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (CDK4/6 inhibitor), not a conventional cytotoxic |
| Myelosuppression Risk | Medium to high; bone marrow suppression is a recognised common adverse event of CDK4/6 inhibitors, and preclinical work notes palbociclib-induced myelosuppression |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Complete blood count; liver and renal function |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-palbociclib-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for palbociclib. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The mean maximum observed concentration (C max ) of palbociclib is generally observed between 6 to 12 hours (time to reach maximum concentration, T max ) following oral administration. The mean absolute bioavailability of IBRANCE after an oral 125 mg dose is 46%." |
| Distribution | "Binding of palbociclib to human plasma proteins in vitro was approximately 85%, with no concentration dependence over the concentration range of 500 ng/mL to 5000 ng/mL. The mean fraction unbound (f u ) of palbociclib in human plasma in vivo increased incrementally with worsening hepatic function." |
| Metabolism | "In vitro and in vivo studies indicated that palbociclib undergoes hepatic metabolism in humans. Following oral administration of a single 125 mg dose of [ 14 C]palbociclib to humans, the primary metabolic pathways for palbociclib involved oxidation and sulfonation, with acylation and glucuronidation contributing as minor pathways." |
| Elimination | "The geometric mean apparent oral clearance (CL/F) of palbociclib was 63.1 L/hr (29% CV), and the mean (± standard deviation) plasma elimination half-life was 29 (±5) hours in patients with advanced breast cancer." |

Source: [DailyMed: Ibrance (palbociclib) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e0e6412f-50b4-4fd4-9364-62818d121a07), label version 2026-07-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-palbociclib-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified. Major interactions include **clarithromycin**, **cobicistat**, **deferiprone** and **samarium (153Sm) lexidronam**. Many moderate interactions were also listed, for example aprepitant, dexamethasone, cimetidine, simvastatin, saxagliptin, miconazole, clotrimazole, cisapride and cilostazol.
- **Adverse event signals from the literature**: bone marrow suppression, gastrointestinal toxicity, interstitial lung disease and thromboembolic events have been reported with CDK4/6 inhibitors.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
Rheumatoid arthritis has biologically plausible but indirect support (one case report, one cohort study, and preclinical studies) and no clinical trials, so it is a research question rather than an actionable repurposing candidate. Other predictions rest on model scores alone or are contradicted by safety signals.

<!-- review:begin nz-lic-20261106-palbociclib-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Other predictions rest on model scores alone or are contradicted by safety signals. In addition, all three New Zealand authorizations are valid and the drug is marketed, but the package insert safety data are missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-palbociclib-2 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data
- Review of the full text of the 2025 cohort study (PMID 40504547) on immune-mediated diseases in CDK4/6 inhibitor patients
- Controlled clinical evidence, starting with an exploratory trial in rheumatoid arthritis, with myelosuppression and infection risk weighed against benefit

<!-- review:begin nz-lic-20261106-palbociclib-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Controlled clinical evidence, starting with an exploratory trial in rheumatoid arthritis, with myelosuppression and infection risk weighed against benefit / Clarification of the New Zealand regulatory pathway given the three valid licences" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-palbociclib-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All three authorizations are valid; the drug is currently marketed, according to the data compiled for this report" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "In addition, all three New Zealand authorizations are valid and the drug is marketed, but the package insert safety data are missing" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Clarification of the New Zealand regulatory pathway given the three valid licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ibrance (palbociclib) prescribing information, U.S. Pharmaceuticals](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=89a142d5-7e61-48bf-9e77-e2cd124c4792) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Ibrance (palbociclib) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e0e6412f-50b4-4fd4-9364-62818d121a07) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Palbociclib Pfizer added as a quotation | Added a sourced section | [Palbociclib Pfizer — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PalbociclibPfizerTab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

