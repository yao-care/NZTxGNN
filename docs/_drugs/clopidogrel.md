---
layout: default
title: Clopidogrel
parent: Model Prediction Only (L5)
nav_order: 113
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
description: "Clopidogrel: predicted new indication Migraine disorder (evidence level L5). Approved use: Acute coronary syndrome"
monitor_inn: "CLOPIDOGREL"
predicted_indications: ["migraine with brainstem aura", "migraine disorder", "osteoarthritis", "tendinitis", "myositis fibrosa", "idiopathic granulomatous myositis", "rheumatoid arthritis"]
---

# Clopidogrel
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

## Clopidogrel: From Acute Coronary Syndrome to Migraine Disorder
{: .text-alpha }

## One-Sentence Summary

Clopidogrel is an antiplatelet drug originally used for acute coronary syndrome, intracranial embolism and ST-elevation myocardial infarction.
The TxGNN model predicts it may be effective for **migraine disorder**, particularly migraine associated with a patent foramen ovale (PFO) or right-to-left shunt.
So far, **6 clinical trials** (2 directly relevant to clopidogrel) and **more than 20 publications** support this direction, but efficacy remains unconfirmed.

*Note: Migraine disorder (rank 2) was chosen as the lead indication because it has the strongest evidence among the eight predictions. The top-ranked prediction by score, migraine with brainstem aura, has no registered trials and only indirect literature on migraine with aura in general.*

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Acute coronary syndrome; intracranial embolism; ST-elevation myocardial infarction (the New Zealand licence record has no indication text) |
| Predicted New Indication | Migraine disorder (TxGNN rank 2; the rank 1 prediction is migraine with brainstem aura) |
| TxGNN Prediction Score | 0.9944 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold (research question) |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for clopidogrel: "Clopidogrel is an inhibitor of platelet activation and aggregation through the irreversible binding of its active metabolite to the P2Y 12 class of ADP receptors on platelets." ([DailyMed: Plavix (clopidogrel) prescribing information, Sanofi-Aventis U.S. LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de8b0b67-eb25-4684-83b5-7ad785314227), label version 2025-05-30; accessed 2026-11-19.) Clopidogrel is known as a P2Y12 receptor inhibitor that reduces platelet aggregation, which is why it is used in acute coronary syndrome and thrombotic events.

The proposed link to migraine runs through platelets. In people with a PFO or other right-to-left shunt, platelet-derived microemboli or vasoactive substances such as serotonin may bypass the lungs' filtering. These could trigger cortical spreading depression, the process thought to underlie migraine aura. By blocking P2Y12-mediated platelet aggregation, clopidogrel could reduce this trigger. Preclinical papers on P2Y12 receptors in mouse migraine models add some biological plausibility.

The evidence is limited to a subpopulation: migraine with PFO or right-to-left shunt, and migraine arising after closure of an atrial septal defect. The relationship between the original cardiovascular indications and migraine is therefore indirect (shared thrombotic and platelet biology), and benefit in migraine generally has not been shown.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT05546320](https://clinicaltrials.gov/study/NCT05546320) | Phase 2 | Completed | 1000 | COMPETE: anticoagulation vs antiplatelet therapy vs migraine-specific medication in migraine with PFO (most relevant trial; results should be reviewed) |
| [NCT00799045](https://clinicaltrials.gov/study/NCT00799045) | Phase 4 | Completed | 220 | CANOA: clopidogrel added to aspirin to prevent new-onset migraine after transcatheter ASD closure |
| [NCT02938182](https://clinicaltrials.gov/study/NCT02938182) | Phase 4 | Unknown | 50 | Clopidogrel for migraine with right-to-left shunt; small, status and reporting uncertain |
| [NCT04946734](https://clinicaltrials.gov/study/NCT04946734) | Phase 3 | Active, not recruiting | 440 | SPRING: PFO closure vs medication for migraine (device trial; indirect evidence only) |
| [NCT00562289](https://clinicaltrials.gov/study/NCT00562289) | Phase 3 | Completed | 664 | CLOSE: PFO closure vs anticoagulants vs antiplatelet therapy for stroke recurrence (migraine not the primary endpoint) |
| [NCT04100135](https://clinicaltrials.gov/study/NCT04100135) | N/A | Terminated | 7 | GORE CARDIOFORM septal occluder for migraine (device study, no bearing on clopidogrel) |

<!-- review:begin nz-ct-20261224-clopidogrel-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name clopidogrel and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| migraine disorder | [NCT00799045](https://clinicaltrials.gov/study/NCT00799045) | Phase 4 | Completed | 220 | 2008-10 | 2016-12 |
| migraine disorder | [NCT02938182](https://clinicaltrials.gov/study/NCT02938182) | Phase 4 | Unknown | 50 | 2016-10 | 2023-10 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 2 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-clopidogrel-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [42526943](https://pubmed.ncbi.nlm.nih.gov/42526943/) | 2026 | RCT (multicentre, open label) | BMJ | Antithrombotic treatment for migraine prevention in patients with PFO; results could not be verified from the title and abstract provided |
| [26551304](https://pubmed.ncbi.nlm.nih.gov/26551304/) | 2015 | RCT | JAMA | CANOA: clopidogrel plus aspirin vs aspirin alone for migraine after ASD closure |
| [32965476](https://pubmed.ncbi.nlm.nih.gov/32965476/) | 2021 | RCT (1-year follow-up) | JAMA Cardiol | One-year CANOA results; clopidogrel for 3 months after closure lowered new-onset migraine, with longer-term outcomes after stopping examined |
| [39989443](https://pubmed.ncbi.nlm.nih.gov/39989443/) | 2025 | Systematic review | Headache | Role of antithrombotic drugs in migraine prevention |
| [24836213](https://pubmed.ncbi.nlm.nih.gov/24836213/) | 2014 | RCT (pilot) | Cephalalgia | Pilot randomised trial of clopidogrel as migraine prophylaxis |
| [38109984](https://pubmed.ncbi.nlm.nih.gov/38109984/) | 2024 | Study design | Am Heart J | Design and rationale of COMPETE |
| [32848048](https://pubmed.ncbi.nlm.nih.gov/32848048/) | 2020 | Cohort/case series | J Investig Med | Clopidogrel 75 mg/day added to existing prophylaxis in drug-refractory migraine with PFO |
| [30478066](https://pubmed.ncbi.nlm.nih.gov/30478066/) | 2018 | Retrospective cohort | Neurology | Off-label thienopyridine therapy in migraineurs with PFO |
| [24770421](https://pubmed.ncbi.nlm.nih.gov/24770421/) | 2014 | Retrospective review | Cephalalgia | Clopidogrel as primary therapy for migraineurs with right-to-left shunt |
| [30478067](https://pubmed.ncbi.nlm.nih.gov/30478067/) | 2018 | Open-label pilot | Neurology | Ticagrelor (a related P2Y12 inhibitor) in refractory migraine with PFO |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2648954 | Arrow - Clopid | Clopidogrel | Tab 75 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-clopidogrel-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for clopidogrel. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "After single and repeated oral doses of 75 mg per day, clopidogrel is rapidly absorbed. Absorption is at least 50%, based on urinary excretion of clopidogrel metabolites." |
| Metabolism | "Clopidogrel is extensively metabolized by two main metabolic pathways: one mediated by esterases and leading to hydrolysis into an inactive carboxylic acid derivative (85% of circulating metabolites) and one mediated by multiple cytochrome P450 enzymes. Cytochromes first oxidize clopidogrel to a 2-oxo-clopidogrel intermediate metabolite." |
| Elimination | "Following an oral dose of 14 C -labeled clopidogrel in humans, approximately 50% of total radioactivity was excreted in urine and approximately 46% in feces over the 5 days postdosing. After a single, oral dose of 75 mg, clopidogrel has a half-life of approximately 6 hours." |

Source: [DailyMed: clopidogrel prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b573aefa-e337-478f-97e4-eb8472a7e497), label version 2023-09-08; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-clopidogrel-1 -->

<!-- review:begin nz-lsmpc-20261225-clopidogrel-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Clopid, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Prevention of vascular ischaemia associated with atherothrombotic events (MI, stroke and vascular death) in patients with a history of symptomatic atherosclerotic disease.
> Acute Coronary Syndrome

Source: [Arrow - Clopid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/arrowClopidtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2648954; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-clopidogrel-1 -->

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text)**: acute liver failure, hepatitis, blood coagulation disease, injury, thrombocytopenic purpura, active peptic ulcer disease, intracranial haemorrhage.
- **Drug Interactions**: 100 interactions were identified. Major ones include:
  - Proton pump inhibitors: omeprazole, esomeprazole, rabeprazole
  - Pioglitazone
  - Loperamide
  - Repaglinide
  
  Moderate interactions include acetylsalicylic acid (aspirin), morphine, cimetidine, clarithromycin, bupropion, lansoprazole and pantoprazole.
- **Other signals from the literature**: bleeding events (e.g., haemarthrosis, intracerebral haemorrhage with celecoxib co-use) and rare case reports of clopidogrel-associated inflammatory arthritis.

Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold (research question)**

**Rationale:**
There are randomised data for clopidogrel in migraine, but they are a small pilot RCT and a post-ASD-closure trial (CANOA) rather than confirmatory trials in general migraine. The Phase 3 trials listed test PFO closure, not clopidogrel. Benefit appears confined to PFO-associated or post-closure migraine. The other predictions are weaker: osteoarthritis, tendinitis, myositis and rheumatoid arthritis rest on model scores alone, and the rheumatoid arthritis literature includes possible harm signals.

<!-- review:begin nz-lic-20261031-clopidogrel-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Benefit appears confined to PFO-associated or post-closure migraine. In New Zealand, the only licence is cancelled and the package insert data are unavailable, so a safety screen cannot yet be completed." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-clopidogrel-1 -->

**To proceed, the following is needed:**
- Review the results of COMPETE (NCT05546320) and the 2026 BMJ trial (PMID 42526943)
- Package insert warnings and contraindications from Medsafe (a blocking data gap)
- Mechanism of action data from DrugBank
- A bleeding-risk assessment for a non-cardiovascular population, including the interactions listed above (notably with proton pump inhibitors and NSAIDs)
- A decision on whether to target only migraine patients with a confirmed PFO or right-to-left shunt

<!-- review:begin nz-lic-20261031-clopidogrel-2 -->

> **Review correction (2026-10-31)**: Originally stated: "A decision on whether to target only migraine patients with a confirmed PFO or right-to-left shunt / Confirmation of the availability of a clopidogrel product in New Zealand, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-clopidogrel-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "In New Zealand, the only licence is cancelled and the package insert data are unavailable, so a safety screen cannot yet be completed" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "Confirmation of the availability of a clopidogrel product in New Zealand, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Plavix (clopidogrel) prescribing information, Sanofi-Aventis U.S. LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de8b0b67-eb25-4684-83b5-7ad785314227) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: clopidogrel prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b573aefa-e337-478f-97e4-eb8472a7e497) |
| 2026-12-24 | Registered trials for the predicted indications listed (2 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Arrow - Clopid added as a quotation | Added a sourced section | [Arrow - Clopid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/arrowClopidtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

