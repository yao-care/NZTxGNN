---
layout: default
title: Paclitaxel
parent: Model Prediction Only (L5)
nav_order: 344
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-19
monitor_inn: "PACLITAXEL"
predicted_indications: ["parameningeal embryonal rhabdomyosarcoma", "botryoid-type embryonal rhabdomyosarcoma of the vagina"]
description: "Paclitaxel: predicted new indication Parameningeal embryonal rhabdomyosarcoma (evidence level L5). In New Zealand: 11 Pharmac Schedule items"
---

# Paclitaxel
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Paclitaxel: Parameningeal embryonal rhabdomyosarcoma
{: .text-alpha }

## One-Sentence Summary

Paclitaxel is a microtubule-stabilising cytotoxic chemotherapy drug, originally used for ovarian cancer.
with **43 clinical trials** and **20 publications** compiled for this prediction. However, paclitaxel is already an established standard of care in breast cancer, so this is not a true repurposing candidate. The finding largely confirms existing clinical practice.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Parameningeal embryonal rhabdomyosarcoma |
| TxGNN Prediction Score | 0.9973 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (11 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 11 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for paclitaxel: "Paclitaxel protein-bound particles for injectable suspension (albumin-bound) is a microtubule inhibitor that promotes the assembly of microtubules from tubulin dimers and stabilizes microtubules by preventing depolymerization. This stability results in the inhibition of the normal dynamic reorganization of the microtubule network that is essential for vital interphase and mitotic cellular functions." ([DailyMed: Paclitaxel Protein-Bound Particles For Injectable Suspension (Albumin-Bound) (paclitaxel) prescribing information, NorthStar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e9d5093-fbfc-470a-8520-811c46a8870c), label version 2025-09-17; accessed 2026-11-19.) Based on well-known pharmacology, paclitaxel stabilises microtubules, causing mitotic arrest and apoptosis in rapidly dividing tumour cells. This action does not depend on tumour type or hormone-receptor status.

Ovarian cancer and breast cancer are both epithelial solid tumours that respond to taxane-based chemotherapy. Reviews in the compiled literature (e.g. PMID 10791395 and 9282422) describe taxanes as evidence-based components of therapy for advanced breast, lung and ovarian carcinomas, and note that paclitaxel's licence was extended to breast cancer.

The predicted indication therefore fits the mechanism well. Because paclitaxel is already used in breast cancer, the prediction mainly validates the model rather than pointing to a new use. The supplied trial list also shows mostly Phase 1/2 evidence for paclitaxel-specific effects in this setting.

Other predicted indications in the data (ranked 2 to 10) are mostly breast cancer subtypes or anatomical variants. Ehrlich tumour (a mouse model), bilateral and nipple carcinoma, and two rhabdomyosarcoma entries have only preclinical, case-report or no evidence, and were rated Hold.

## Clinical Trial Evidence

The most relevant trials for paclitaxel in female breast carcinoma (the data contained many more, including several Phase 3 combination studies):

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00003539](https://clinicaltrials.gov/study/NCT00003539) | Phase 2 | Completed | 50 | Weekly paclitaxel plus trastuzumab in metastatic breast cancer; single-arm efficacy evidence |
| [NCT00006120](https://clinicaltrials.gov/study/NCT00006120) | Phase 2 | Unknown | Not reported | Randomised comparison of two schedules of docetaxel or paclitaxel in metastatic breast cancer |
| [NCT00006459](https://clinicaltrials.gov/study/NCT00006459) | Phase 3 | Completed | Not reported | Gemcitabine plus paclitaxel versus paclitaxel in unresectable or metastatic breast cancer |
| [NCT00667251](https://clinicaltrials.gov/study/NCT00667251) | Phase 3 | Completed | 652 | Taxane-based chemotherapy with lapatinib or trastuzumab as first-line therapy for HER2-positive metastatic breast cancer |
| [NCT00553358](https://clinicaltrials.gov/study/NCT00553358) | Phase 3 | Completed | 455 | Neo-ALTTO: neoadjuvant lapatinib, trastuzumab or both plus paclitaxel in HER2-positive breast cancer |
| [NCT01822314](https://clinicaltrials.gov/study/NCT01822314) | Phase 3 | Completed | 632 | Neoadjuvant nab-paclitaxel versus solvent-based paclitaxel followed by anthracycline regimens |
| [NCT00513292](https://clinicaltrials.gov/study/NCT00513292) | Phase 3 | Completed | 280 | Neoadjuvant FEC then paclitaxel plus trastuzumab compared with the reverse sequence in HER2-positive operable breast cancer |
| [NCT00431080](https://clinicaltrials.gov/study/NCT00431080) | Phase 3 | Completed | 478 | Dose-dense adjuvant FE75C followed by docetaxel versus paclitaxel in node-positive breast cancer |
| [NCT00075270](https://clinicaltrials.gov/study/NCT00075270) | Phase 3 | Completed | 580 | Lapatinib plus paclitaxel versus paclitaxel alone in first-line metastatic breast cancer |
| [NCT05020860](https://clinicaltrials.gov/study/NCT05020860) | Phase 2 | Recruiting | 185 | Neoadjuvant systemic therapy study; paclitaxel-specific contribution unclear |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [10791395](https://pubmed.ncbi.nlm.nih.gov/10791395/) | 2000 | Review | Lancet | Paclitaxel and docetaxel are accepted evidence-based components of therapy for advanced breast, lung and ovarian cancers; paclitaxel approved in the USA for adjuvant node-positive breast cancer |
| [9282422](https://pubmed.ncbi.nlm.nih.gov/9282422/) | 1997 | Review | Drug and Therapeutics Bulletin | Licence extended to first-line ovarian cancer and metastatic breast cancer |
| [11147586](https://pubmed.ncbi.nlm.nih.gov/11147586/) | 2000 | Phase 2 clinical study | Cancer | Doxorubicin plus paclitaxel in metastatic breast carcinoma; efficacy and toxicity, with prior anthracycline therapy influencing results |
| [11745249](https://pubmed.ncbi.nlm.nih.gov/11745249/) | 2001 | Clinical study | Cancer | Paclitaxel in multimodality treatment of inflammatory breast carcinoma |
| [9296218](https://pubmed.ncbi.nlm.nih.gov/9296218/) | 1997 | Dose-finding study | Annals of Oncology | Maximum tolerated doses of 3-hour paclitaxel with cyclophosphamide in advanced breast cancer |
| [10898354](https://pubmed.ncbi.nlm.nih.gov/10898354/) | 2000 | Review | Cancer | Developments in breast cancer chemotherapy, including taxanes |
| [24823476](https://pubmed.ncbi.nlm.nih.gov/24823476/) | 2014 | Translational | Nature Communications | TEKT4 germline variants enriched after treatment, linked to paclitaxel resistance |
| [39317691](https://pubmed.ncbi.nlm.nih.gov/39317691/) | 2024 | Computational/preclinical | Chemical Biology & Drug Design | Paclitaxel combinations and in vivo biomarkers in breast carcinoma |
| [20665703](https://pubmed.ncbi.nlm.nih.gov/20665703/) | 2011 | Preclinical | Journal of Cellular Physiology | ZD6474 enhances paclitaxel antiproliferative and apoptotic effects in breast carcinoma cells |
| [32086991](https://pubmed.ncbi.nlm.nih.gov/32086991/) | 2020 | Preclinical | Cancer Science | Targeting claudin-4 enhances chemosensitivity in triple-negative breast cancer |

## New Zealand Market Information

Approved indication text was not available for any of them.

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204088 | Baxter | Paclitaxel | Inj 1 mg for ECP | Yes |
| 2207672 | Paclitaxel Ebewe | Paclitaxel | Inj 150 mg | Yes |
| 2271826 | Anzatax | Paclitaxel | Inj 150 mg | Yes |
| 2394588 | Paclitaxel Actavis | Paclitaxel | Inj 150 mg | Yes |
| 2316978 | Paclitaxel Ebewe | Paclitaxel | Inj 30 mg | Yes |
| 2207664 | Paclitaxel Ebewe | Paclitaxel | Inj 6 mg per ml, 16.7 ml vial | Yes |
| 2271834 | Anzatax | Paclitaxel | Inj 6 mg per ml, 16.7 ml vial | Yes |
| 2394561 | Paclitaxel Actavis | Paclitaxel | Inj 6 mg per ml, 16.7 ml vial | Yes |
| 2207680 | Paclitaxel Ebewe | Paclitaxel | Inj 6 mg per ml, 50 ml vial | Yes |
| 2271818 | Anzatax | Paclitaxel | Inj 6 mg per ml, 50 ml vial | Yes |
| 2394596 | Paclitaxel Actavis | Paclitaxel | Inj 6 mg per ml, 50 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-paclitaxel-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Paclitaxel Ebewe, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Primary treatment of ovarian cancer in combination with a platinum agent.
> Treatment of metastatic ovarian cancer and metastatic breast cancer, after failure of standard therapy.

Source: [Paclitaxel Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PaclitaxelEbeweinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2207664; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-paclitaxel-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (taxane, microtubule stabiliser) |
| Emetogenicity Classification | Low |
| Monitoring Items | Complete blood count with differential, liver function, renal function, and neurological assessment for peripheral neuropathy |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-paclitaxel-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for paclitaxel. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Following paclitaxel protein-bound particles for injectable suspension (albumin-bound) administration to patients with solid tumors, paclitaxel is evenly distributed into blood cells and plasma and is highly bound to plasma proteins (94%). The total volume of distribution is approximately 1741 L; the large volume of distribution indicates extensive extravascular distribution and/or tissue binding of paclitaxel." |
| Elimination | "At the clinical dose range of 80 to 300 mg/m 2 (0.31 to 1.15 times the maximum approved recommended dosage), the mean total clearance of paclitaxel ranges from 13 to 30 L/h/m 2 and the mean terminal half-life ranges from 13 to 27 hours." |
| Metabolism | "In vitro studies with human liver microsomes and tissue slices showed that paclitaxel in paclitaxel protein-bound particles for injectable suspension (albumin-bound) was metabolized primarily to 6α-hydroxypaclitaxel by CYP2C8; and to two minor metabolites, 3'- p -hydroxypaclitaxel and 6α, 3'- p -dihydroxypaclitaxel, by CYP3A4." |
| Excretion | "After a 30-minute infusion of 260 mg/m 2 doses of paclitaxel protein-bound particles for injectable suspension (albumin-bound), the mean values for cumulative urinary recovery of unchanged drug (4%) indicated extensive non-renal clearance. Less than 1% of the total administered dose was excreted in urine as the metabolites 6α-hydroxypaclitaxel and 3'- p -hydroxypaclitaxel." |

Source: [DailyMed: Paclitaxel Protein-Bound Particles For Injectable Suspension (Albumin-Bound) (paclitaxel) prescribing information, NorthStar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e9d5093-fbfc-470a-8520-811c46a8870c), label version 2026-11-30; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-paclitaxel-1 -->

## Safety Considerations

- **Disease associations flagged in the knowledge graph (not label text):** neutropenia, agranulocytosis, thrombocytopenia, anaemia, liver disease, kidney disease, gallbladder disease, peripheral neuropathy, myocardial infarction, sudden cardiac arrest, hypotensive disorder, asthma, diabetes mellitus and diabetic ketoacidosis, psoriasis, hyperbilirubinaemia (including Gilbert syndrome), and several psychiatric conditions (anxiety, neurotic and dysthymic disorders). These should be treated as signals to verify against the package insert, not confirmed contraindications.
- **Drug interactions:** the interaction query returned 100 interacting drugs; the first 20 are shown in the data compiled for this report. Moderate-level interactions include aprepitant, cimetidine, clarithromycin, clotrimazole, dexamethasone, eliglustat, metronomidazole, miconazole, rolapitant, rosuvastatin, simvastatin, tinidazole and troglitazone. Minor: ascorbic acid and levofloxacin. Several others (glimepiride, doxycycline, morphine, metformin, omeprazole) are of unknown severity.
- The literature also documents paclitaxel-related adverse events, including pneumonitis, peripheral neuropathy, corneal lesions, uveitis and hand-foot-type skin reactions.

Please refer to the package insert for formal warnings and contraindications.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
Paclitaxel has a clear mechanistic fit and extensive trial activity in breast cancer, including several completed Phase 3 trials. However, most of those trials test combinations, so paclitaxel's own contribution is not isolated, and it is already standard of care. This is therefore confirmation of existing use rather than new repurposing. Evidence is rated L2 for this indication because of the limited paclitaxel-specific Phase 2/3 data in the compiled set.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (a blocking data gap for safety screening), from the Medsafe data sheet
- Mechanism of action data from DrugBank
- Confirmation of the paclitaxel-specific effect in breast cancer from monotherapy or head-to-head Phase 3 data
- A myelosuppression and neuropathy monitoring plan, and a review of drug interactions (particularly CYP-active agents)

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available in the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Paclitaxel Protein-Bound Particles For Injectable Suspension (Albumin-Bound) (paclitaxel) prescribing information, NorthStar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e9d5093-fbfc-470a-8520-811c46a8870c) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Paclitaxel Protein-Bound Particles For Injectable Suspension (Albumin-Bound) (paclitaxel) prescribing information, NorthStar Rx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1e9d5093-fbfc-470a-8520-811c46a8870c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Paclitaxel Ebewe added as a quotation | Added a sourced section | [Paclitaxel Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/PaclitaxelEbeweinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

