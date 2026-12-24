---
layout: default
title: Daunorubicin
parent: Model Prediction Only (L5)
nav_order: 137
evidence_level: L5
indication_count: 10
monitor_inn: "DAUNORUBICIN"
predicted_indications: ["Hodgkins lymphoma", "vertebral anomalies and variable endocrine and T-cell dysfunction", "ganglioneuroblastoma (disease)", "neuroblastoma", "ALK-positive large B-cell lymphoma", "adenosarcoma", "retroperitoneal neoplasm", "small cell lung carcinoma", "primary pulmonary lymphoma", "pulmonary blastoma"]
last_modified_at: 2026-11-20
description: "Daunorubicin: predicted new indication Hodgkins lymphoma (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Daunorubicin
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

## Daunorubicin: anthracycline topoisomerase II inhibitor → Hodgkins lymphoma
{: .text-alpha }

## One-Sentence Summary

Daunorubicin is an anthracycline chemotherapy drug that damages DNA and blocks topoisomerase II in rapidly dividing cancer cells.
The TxGNN model predicts it may be effective for **Hodgkins lymphoma**, with a score of 0.9981.
Direct support is limited: **2 Phase 2 trials** (both multi-drug regimens, one in non-Hodgkin lymphoma) and **literature that mostly concerns related lymphomas or general anthracycline use**.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hodgkins lymphoma |
| TxGNN Prediction Score | 0.9981 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Daunorubicin intercalates into DNA and inhibits topoisomerase II. This description reflects the general known pharmacology of the anthracycline class. According to the Mechanism of Action section of the US FDA-approved prescribing information for daunorubicin: "Daunorubicin has antimitotic and cytotoxic activity through a number of proposed mechanisms of action. Daunorubicin forms complexes with DNA by intercalation between base pairs. It inhibits topoisomerase II activity by stabilizing the DNA-topoisomerase II complex, preventing the religation portion of the ligation-religation reaction that topoisomerase II catalyzes." ([DailyMed: daunorubicin hydrochloride prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff6b9bd4-8a9f-400f-a0b9-70e25fa8a28f), label version 2025-05-21; accessed 2026-11-19.)

Doxorubicin, a closely related anthracycline, is a core component of the standard ABVD regimen for Hodgkin lymphoma. That gives a plausible mechanistic reason why daunorubicin could be active in the same disease.

However, this is an indirect argument. The supporting trials are multi-agent regimens, so the contribution of daunorubicin alone cannot be separated, and none of the studies directly examines daunorubicin in Hodgkin lymphoma. Because no cited study addresses Hodgkin lymphoma itself, the evidence level is capped at L5 (model prediction with only indirect support).

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00002471](https://clinicaltrials.gov/study/NCT00002471) | Phase 2 | Completed | Not reported | Intensive short-course combination chemotherapy in poor-risk non-lymphoblastic lymphoma, acute B-lymphoblastic leukaemia and recurrent non-Hodgkin lymphoma; a combination regimen, so daunorubicin's effect cannot be isolated |
| [NCT00002691](https://clinicaltrials.gov/study/NCT00002691) | Phase 2 | Completed | Not reported | LSA5 protocol for advanced paediatric and adolescent non-Hodgkin lymphoma; shows anthracycline activity in lymphoma but not in Hodgkin lymphoma |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [30231396](https://pubmed.ncbi.nlm.nih.gov/30231396/) | 2018 | Review | ASCO Educational Book | Anthracyclines (including daunorubicin) form the backbone of regimens for childhood leukaemia and Hodgkin lymphoma; focus is cardiotoxicity |
| [17610809](https://pubmed.ncbi.nlm.nih.gov/17610809/) | 2007 | Systematic review | Health Technology Assessment | Cardioprotection against anthracycline toxicity in children with cancer |
| [14584273](https://pubmed.ncbi.nlm.nih.gov/14584273/) | 2003 | Review | Gan to Kagaku Ryoho | Haematological tumours overview; ABVD is first-line for advanced Hodgkin lymphoma (daunorubicin is discussed for AML) |
| [10410671](https://pubmed.ncbi.nlm.nih.gov/10410671/) | 1999 | Review | Gan to Kagaku Ryoho | Haematological tumours overview; standard regimens for advanced Hodgkin lymphoma |
| [11699226](https://pubmed.ncbi.nlm.nih.gov/11699226/) | 2001 | Clinical study | Leukemia & Lymphoma | Liposomal daunorubicin in COP-X for relapsed/refractory non-Hodgkin lymphoma; 81% response |
| [11398876](https://pubmed.ncbi.nlm.nih.gov/11398876/) | 2001 | Clinical study | Annals of Oncology | Liposomal daunorubicin in relapsed or refractory non-Hodgkin lymphoma |
| [9387047](https://pubmed.ncbi.nlm.nih.gov/9387047/) | 1997 | Clinical study | Investigational New Drugs | Liposomal daunorubicin in 19 patients with relapsed or refractory lymphoma; limited responses at higher dose |
| [3855571](https://pubmed.ncbi.nlm.nih.gov/3855571/) | 1985 | Clinical study | Scandinavian Journal of Haematology | High-dose ara-C with m-AMSA or daunorubicin in relapsed acute leukaemia and lymphoblastic non-Hodgkin lymphoma |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2710978 | Baxter | Daunorubicin | Inj 18.7 mg for ECP | Yes |
| 2710986 | Pfizer | Daunorubicin | Inj 18.7 mg vial | Yes |
| 2204193 | Baxter | Daunorubicin | Inj 20 mg for ECP | Yes |
| 2720922 | Cerubidine | Daunorubicin | Inj 20 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (anthracycline class) |
| Myelosuppression Risk | High (neutropenia and thrombocytopenia expected with anthracyclines) |
| Emetogenicity Classification | Moderate |
| Monitoring Items | CBC with differential, liver and renal function, cardiac function (anthracycline cardiotoxicity) |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-daunorubicin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for daunorubicin (listed in the United States as daunorubicin hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Daunorubicin hydrochloride is rapidly and widely distributed in tissues, with highest levels in the spleen, kidneys, liver, lungs, and heart. The drug binds to many cellular components, particularly nucleic acids." |
| Metabolism and Elimination | "Daunorubicin hydrochloride is extensively metabolized in the liver and other tissues, mainly by cytoplasmic aldo-keto reductases, producing daunorubicinol, the major metabolite which has antineoplastic activity. Approximately 40% of the drug in the plasma is present as daunorubicinol within 30 minutes and 60% in 4 hours after a dose of daunorubicin." |

Source: [DailyMed: daunorubicin hydrochloride prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff6b9bd4-8a9f-400f-a0b9-70e25fa8a28f), label version 2025-05-21; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-daunorubicin-1 -->

## Safety Considerations

- **Drug Interactions**: Interaction screening returned 100 entries. Major-level interactions include cisapride, dolasetron, papaverine, deferiprone and macimorelin. Moderate-level interactions include famotidine, loperamide, clarithromycin, ondansetron, granisetron, palonosetron, levofloxacin and rolapitant.

Please refer to the package insert for other safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9981) and the mechanism is plausible given the use of a related anthracycline in standard Hodgkin lymphoma regimens. However, no cited study directly examines daunorubicin in Hodgkin lymphoma, and the trials found are multi-drug regimens, partly in non-Hodgkin lymphoma.

**To proceed, the following is needed:**
- Studies that directly assess daunorubicin in Hodgkin lymphoma, ideally separating its contribution from the rest of a regimen
- Comparison against the established ABVD regimen
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism-of-action data
- A cardiac and haematological safety monitoring plan

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-20 | "Detailed mechanism-of-action data were not available in the data compiled for this report, so this description reflects the general known pharmacology of the anthracycline class" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: daunorubicin hydrochloride prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff6b9bd4-8a9f-400f-a0b9-70e25fa8a28f) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism and Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: daunorubicin hydrochloride prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ff6b9bd4-8a9f-400f-a0b9-70e25fa8a28f) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

