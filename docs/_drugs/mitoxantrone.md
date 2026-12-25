---
layout: default
title: Mitoxantrone
parent: Model Prediction Only (L5)
nav_order: 307
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
monitor_inn: "mitoxantrone"
predicted_indications: ["upper aerodigestive tract neoplasm", "small cell lung carcinoma", "primary pulmonary lymphoma", "well-differentiated fetal adenocarcinoma of the lung", "pulmonary blastoma", "head and neck cancer", "bladder exstrophy-epispadias-cloacal exstrophy complex"]
description: "Mitoxantrone: predicted new indication Upper aerodigestive tract neoplasm (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Mitoxantrone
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

## Mitoxantrone: Upper aerodigestive tract neoplasm (rank 1); head and neck cancer (rank 7) has the strongest evidence (upper aerodigestive tract neoplasm)
{: .text-alpha }

## One-Sentence Summary

Mitoxantrone is a cytotoxic anthracenedione chemotherapy agent, originally used for acute myeloid leukaemia (AML) and related myeloid disorders.
The TxGNN model predicts it may be effective for **upper aerodigestive tract neoplasm** (highest score). The best-supported candidate in the data compiled for this report is **head and neck cancer**, with **6 clinical trials** and **20 publications** supporting that direction.
Evidence for the top-ranked prediction itself is limited to **19 publications** (no registered trials), mostly small phase II studies and pharmacokinetic work.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Upper aerodigestive tract neoplasm (rank 1); head and neck cancer (rank 7) has the strongest evidence (upper aerodigestive tract neoplasm) |
| TxGNN Prediction Score | 0.9978 |
| Evidence Level | L5 for the top prediction (observational and small phase II studies). Head and neck cancer is rated L1 in the compiled data, but this reflects a registered, not-yet-recruiting phase III trial rather than completed phase III results, so it should be read cautiously |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Proceed with Guardrails (head and neck cancer, as a research direction) |

---

## Why is This Prediction Reasonable?

Mitoxantrone is a topoisomerase II inhibitor and DNA intercalator. It causes DNA damage in rapidly dividing cells and can induce immunogenic cell death. According to the Mechanism of Action section of the US FDA-approved prescribing information for mitoxantrone: "Mitoxantrone, a DNA-reactive agent that intercalates into deoxyribonucleic acid (DNA) through hydrogen bonding, causes crosslinks and strand breaks. Mitoxantrone also interferes with ribonucleic acid (RNA) and is a potent inhibitor of topoisomerase II, an enzyme responsible for uncoiling and repairing damaged DNA." ([DailyMed: mitoxantrone prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1634528a-30c5-4309-acc8-4c0293ae14ae), label version 2026-09-01; accessed 2026-11-19.) This mechanism is described in the literature, and mitoxantrone has a similar mode of action to the anthracyclines.

Its established use in AML shows activity against rapidly proliferating malignancies. Historical phase II studies also reported some activity in head and neck, salivary gland and adenoid cystic carcinomas, and in nasopharyngeal carcinoma. This provides a plausible link to upper aerodigestive tract tumours.

The evidence is uneven. Several older head and neck phase II studies showed low response rates (for example, one Southwest Oncology Group study found one partial response among 22 evaluable patients). More recent work on liposomal mitoxantrone has revived interest, including a completed phase Ib study in recurrent or metastatic head and neck cancer, active phase II studies in nasopharyngeal carcinoma, and a registered phase III trial. Immunogenic cell death induction also supports combination with PD-1 blockade.

---

## Clinical Trial Evidence

No clinical trials are registered for the top-ranked prediction (upper aerodigestive tract neoplasm). The trials below relate to the closely related **head and neck cancer** prediction.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04902027](https://clinicaltrials.gov/study/NCT04902027) | Phase 1 | Completed | 45 | Single-arm study of liposomal mitoxantrone in recurrent or metastatic head and neck cancer; safety and early efficacy |
| [NCT05717764](https://clinicaltrials.gov/study/NCT05717764) | Phase 3 | Not yet recruiting | 500 | Liposomal mitoxantrone plus capecitabine vs capecitabine alone in platinum-refractory recurrent or metastatic nasopharyngeal carcinoma; no results yet |
| [NCT06472713](https://clinicaltrials.gov/study/NCT06472713) | Phase 2 | Recruiting | 32 | Liposomal mitoxantrone plus PD-1 blockade in previously treated nasopharyngeal carcinoma |
| [NCT06892431](https://clinicaltrials.gov/study/NCT06892431) | Phase 2 | Not yet recruiting | 150 | JMT101 (anti-EGFR antibody) plus liposomal mitoxantrone in nasopharyngeal cancer after at least two prior lines |
| [NCT07070479](https://clinicaltrials.gov/study/NCT07070479) | Phase 2 | Recruiting | 208 | Bayesian adaptive trial of four regimens, one including liposomal mitoxantrone plus anti-PD-1, in PD-1-resistant nasopharyngeal carcinoma |
| [NCT07354698](https://clinicaltrials.gov/study/NCT07354698) | Phase 4 | Not yet recruiting | 114 | Mitoxantrone as a lymph node tracer in robotic thyroid cancer surgery (imaging use, not antitumour therapy) |

---

<!-- review:begin nz-ct-20261224-mitoxantrone-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name mitoxantrone and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| head and neck cancer | [NCT07354698](https://clinicaltrials.gov/study/NCT07354698) | Phase 4 | Not Yet Recruiting | 114 | 2026-02-01 | 2028-02-01 |
| head and neck cancer | [NCT05717764](https://clinicaltrials.gov/study/NCT05717764) | Phase 3 | Not Yet Recruiting | 500 | 2023-02 | 2027-09 |
| head and neck cancer | [NCT07070479](https://clinicaltrials.gov/study/NCT07070479) | Phase 2 | Recruiting | 208 | 2025-06-24 | 2028-01-30 |
| head and neck cancer | [NCT06892431](https://clinicaltrials.gov/study/NCT06892431) | Phase 2 | Not Yet Recruiting | 150 | 2025-04-01 | 2027-04-30 |
| head and neck cancer | [NCT06472713](https://clinicaltrials.gov/study/NCT06472713) | Phase 2 | Recruiting | 32 | 2024-07-20 | 2027-09-30 |
| head and neck cancer | [NCT04902027](https://clinicaltrials.gov/study/NCT04902027) | Phase 1 | Completed | 45 | 2021-07-01 | 2023-10-23 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 6 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-mitoxantrone-1 -->

## Literature Evidence

Publications for the top-ranked prediction (upper aerodigestive tract neoplasm) and for head and neck cancer:

<!-- review:begin nz-lic-20261106-mitoxantrone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand authorisations are cancelled, and no approved indication text is recorded for either." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mitoxantrone-1 -->

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [39952083](https://pubmed.ncbi.nlm.nih.gov/39952083/) | 2025 | Phase 1b | Oral Oncology | Liposomal mitoxantrone in recurrent or metastatic head and neck squamous cell carcinoma; safety and efficacy |
| [8922205](https://pubmed.ncbi.nlm.nih.gov/8922205/) | 1996 | Phase II | Ann Oncol | EORTC phase II study in adenoid cystic carcinoma of the head and neck |
| [1650529](https://pubmed.ncbi.nlm.nih.gov/1650529/) | 1991 | Phase II | Am J Clin Oncol | 19 patients with incurable head and neck carcinoma; dose adjusted by leukocyte nadir |
| [12045460](https://pubmed.ncbi.nlm.nih.gov/12045460/) | 2002 | Phase II | Anti-Cancer Drugs | Mitoxantrone plus cisplatin in recurrent or metastatic salivary gland malignancies (14 patients) |
| [11290867](https://pubmed.ncbi.nlm.nih.gov/11290867/) | 2001 | Phase II | Anti-Cancer Drugs | Ifosfamide plus mitoxantrone in recurrent or metastatic head and neck squamous cell carcinoma |
| [6511243](https://pubmed.ncbi.nlm.nih.gov/6511243/) | 1984 | Phase II | Invest New Drugs | Southwest Oncology Group study; one partial response in 22 evaluable patients, main toxicities leukopenia and thrombocytopenia |
| [1735075](https://pubmed.ncbi.nlm.nih.gov/1735075/) | 1992 | PK/PD study | Cancer | Pharmacokinetics and pharmacodynamics in 15 patients with advanced nasopharyngeal carcinoma |
| [34659878](https://pubmed.ncbi.nlm.nih.gov/34659878/) | 2021 | Review | Am J Cancer Res | Systemic therapies for salivary gland adenoid cystic carcinoma |
| [31324333](https://pubmed.ncbi.nlm.nih.gov/31324333/) | 2019 | Systematic review | Bull Cancer | Systemic treatments for metastatic or recurrent adenoid cystic carcinoma of the head and neck |
| [3512224](https://pubmed.ncbi.nlm.nih.gov/3512224/) | 1986 | Review | Drug Intell Clin Pharm | General mitoxantrone overview; some activity reported in head and neck cancer |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204096 | Baxter | Mitozantrone | Inj 1 mg for ECP | Yes |
| 2270463 | Mitozantrone Ebewe | Mitozantrone | Inj 2 mg per ml, 10 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-mitoxantrone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Mitozantrone Ebewe, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Mitozantrone Ebewe is indicated for the treatment of:
> • metastatic carcinoma of the breast
> • non-Hodgkin's lymphoma
> • adult acute non-lymphocytic leukaemia (ANLL)
> • chronic myelogenous leukaemia in blast crisis.

Source: [Mitozantrone Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/MitozantroneEbeweinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2270463; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-mitoxantrone-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (anthracenedione, topoisomerase II inhibitor) |
| Myelosuppression Risk | High. Leukopenia and thrombocytopenia are the main toxicities reported in the head and neck studies |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Complete blood count with differential, liver function, renal function, and cardiac function (cardiotoxicity is described in the literature) |
| Handling Protection | Must follow cytotoxic drug handling regulations |

---

<!-- review:begin nz-pk-20261224-mitoxantrone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mitoxantrone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Metabolism and Elimination | "Mitoxantrone is excreted in urine and feces as either unchanged drug or as inactive metabolites. In human studies, 11% and 25% of the dose were recovered in urine and feces, respectively, as either parent drug or metabolite during the 5-day period following drug administration." |

Source: [DailyMed: mitoxantrone prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=accf9569-4b57-4e83-a7db-4e890a75d1ba), label version 2025-07-14; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mitoxantrone-1 -->

## Safety Considerations

- **Contraindications (model associations, not label text)**: liver failure, liver disease, gallbladder disease, epilepsy, heart failure, thrombocytopenia, neutropenia, agranulocytosis, leukopenia, anaemia (including macrocytic anaemia), infectious disease, fungal infectious disease, dermatophytosis. These drug-disease links come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. They should be verified against the official package insert.
- **Drug Interactions**: 355 interactions were identified in total. Major: dolasetron. Moderate: clarithromycin, eliglustat, rolapitant. Minor: levofloxacin. Many others (for example metformin, omeprazole, pantoprazole, morphine) have an unclassified severity.
- **Cardiotoxicity**: the literature includes a review of mitoxantrone cardiotoxicity, so cardiac monitoring is relevant.

The package insert warnings and contraindications could not be obtained for this report and should be reviewed before any further step.

---

## Conclusion and Next Steps

**Decision: Proceed with Guardrails** (head and neck cancer, as a research direction only)

**Rationale:**
- The top-ranked prediction (upper aerodigestive tract neoplasm) rests on small, mostly older phase II studies and has no registered trials, so it is at the research-question stage. Head and neck cancer, a closely related prediction, has the most active development, including a completed phase Ib study and a registered phase III trial in nasopharyngeal carcinoma. That phase III trial has not started recruiting, so efficacy is unconfirmed.
- Mitoxantrone carries significant myelosuppression and cardiotoxicity risks.
- Other predictions are weaker: small cell lung carcinoma (L4, Hold), well-differentiated fetal adenocarcinoma of the lung, pulmonary blastoma and bladder exstrophy complex (L5, Hold; bladder exstrophy is a congenital malformation with no plausible rationale and is likely a network artefact). Primary pulmonary lymphoma (L3) and BCR-ABL1-positive chronic myeloid leukaemia (L2, mainly blast-crisis phase II data in a field dominated by tyrosine kinase inhibitors) remain research questions.

<!-- review:begin nz-lic-20261106-mitoxantrone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand authorisations are cancelled, and mitoxantrone carries significant myelosuppression and cardiotoxicity risks." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mitoxantrone-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Detailed mechanism of action data from DrugBank
- Results from the liposomal mitoxantrone phase II and III trials, noting that these use a different formulation from the conventional injection previously marketed in New Zealand
- Clarification of whether a product would be reintroduced and a cardiac and haematological monitoring plan
- A comparison of mitoxantrone with current standard therapy (for example, platinum-based regimens and immunotherapy) in head and neck cancer

<!-- review:begin nz-lic-20261106-mitoxantrone-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of whether a product would be reintroduced, given the cancelled licences, and a cardiac and haematological monitoring plan" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mitoxantrone-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand authorisations are cancelled, and no approved indication text is recorded for either" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Both New Zealand authorisations are cancelled, and m" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licences" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the compiled drug record, but t" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: mitoxantrone prescribing information, Meitheal Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1634528a-30c5-4309-acc8-4c0293ae14ae) |
| 2026-12-24 | Pharmacokinetics section added (Metabolism and Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: mitoxantrone prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=accf9569-4b57-4e83-a7db-4e890a75d1ba) |
| 2026-12-24 | Registered trials for the predicted indications listed (6 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Mitozantrone Ebewe added as a quotation | Added a sourced section | [Mitozantrone Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/MitozantroneEbeweinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

