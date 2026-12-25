---
layout: default
title: Bosentan
parent: Model Prediction Only (L5)
nav_order: 69
evidence_level: L5
indication_count: 8
monitor_inn: "BOSENTAN"
predicted_indications: ["rheumatoid arthritis", "brachydactyly-syndactyly syndrome", "colobomatous microphthalmia-rhizomelic dysplasia syndrome", "pseudoxanthoma elasticum, forme fruste", "kyphoscoliotic heart disease", "elastoma", "gout", "hypertrichosis (disease)"]
last_modified_at: 2026-11-24
description: "Bosentan: predicted new indication rheumatoid arthritis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Bosentan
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

## Bosentan: dual endothelin receptor antagonist → rheumatoid arthritis
{: .text-alpha }

## One-Sentence Summary

Bosentan is a dual endothelin receptor antagonist (blocking both ETA and ETB receptors). The TxGNN model predicts it may be useful for **rheumatoid arthritis**, with a score of 0.9980. The compiled data contain **no clinical trials** for this disease, and the **literature** consists mainly of animal studies and reviews of related conditions, so the evidence is weak.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | rheumatoid arthritis |
| TxGNN Prediction Score | 0.9980 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Bosentan blocks endothelin receptors. Endothelin signalling contributes to inflammation in the joint lining, to vascular dysfunction and to the release of inflammatory mediators such as TNF and LTB4. This reasoning relies on the published preclinical literature. According to the Mechanism of Action section of the US FDA-approved prescribing information for bosentan: "Bosentan is a specific and competitive antagonist at endothelin receptor types ET A and ET B. Bosentan has a slightly higher affinity for ET A receptors than for ET B receptors. The clinical impact of dual endothelin blockage is unknown." ([DailyMed: Tracleer (bosentan) prescribing information, Actelion Pharmaceuticals US, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=749e42fb-2fe0-45dd-9268-b43bb3f4081c), label version 2025-11-17; accessed 2026-11-19.)

In a mouse model of collagen-induced arthritis, bosentan reduced joint inflammation (PMID 22249931). In a separate mouse model, endothelin receptor blockade also modulated zymosan-induced arthritis (PMID 18515326). These findings give a plausible mechanistic rationale, but they come from animals only. No human studies of bosentan in rheumatoid arthritis were identified.

Much of the other retrieved literature concerns pulmonary hypertension associated with connective tissue disease. That is a different condition and does not directly address rheumatoid arthritis.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

None of the retrieved studies tests bosentan in patients with rheumatoid arthritis. The two most relevant items are animal studies, followed by a single paediatric case report and reviews of related conditions.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [22249931](https://pubmed.ncbi.nlm.nih.gov/22249931/) | 2012 | Preclinical (mouse) | Inflammation Research | Bosentan ameliorated collagen-induced arthritis; TNF-α drives induction of endothelin system genes |
| [18515326](https://pubmed.ncbi.nlm.nih.gov/18515326/) | 2008 | Preclinical (mouse) | Journal of Leukocyte Biology | Endothelins modulate inflammation in zymosan-induced arthritis via LTB4, TNF-α and CXCL-1 |
| [20054770](https://pubmed.ncbi.nlm.nih.gov/20054770/) | 2009 | Case report | Kardiologia Polska | Child with Eisenmenger syndrome treated with bosentan who was later diagnosed with juvenile rheumatoid arthritis; the two diagnoses coexisted and no effect on arthritis was shown |
| [24268012](https://pubmed.ncbi.nlm.nih.gov/24268012/) | 2014 | Review | Rheumatic Diseases Clinics of North America | Pulmonary arterial hypertension related to connective tissue disease: diagnosis and treatment |
| [16218473](https://pubmed.ncbi.nlm.nih.gov/16218473/) | 2005 | Review | Lupus | Pulmonary arterial hypertension in connective tissue diseases, including rheumatoid arthritis to a lesser extent |
| [19487226](https://pubmed.ncbi.nlm.nih.gov/19487226/) | 2009 | Review | Rheumatology (Oxford) | Vasculopathy and pulmonary arterial hypertension in lupus and Sjögren's syndrome |
| [18238768](https://pubmed.ncbi.nlm.nih.gov/18238768/) | 2008 | Review | American Journal of Health-System Pharmacy | Treatment of complications of systemic sclerosis |
| [19851110](https://pubmed.ncbi.nlm.nih.gov/19851110/) | 2010 | Review | Current Opinion in Rheumatology | Rheumatic manifestations of skin disease |

## New Zealand Market Information

<!-- review:begin nz-lic-20261106-bosentan-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Two single-ingredient bosentan licences (Bosentan Dr Reddy's, 62.5 mg and 125 mg tablets) are recorded in the local data, and the market status is listed as marketed. The licence records carry no approved-indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-bosentan-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2550075 | Bosentan Dr Reddy's | Bosentan | Tab 125 mg | Yes |
| 2550067 | Bosentan Dr Reddy's | Bosentan | Tab 62.5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-bosentan-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for bosentan. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The absolute bioavailability of bosentan in normal volunteers is about 50% and is unaffected by food. Bosentan is highly bound (> 98%) to plasma proteins, mainly albumin." |
| Metabolism | "Bosentan has three metabolites, one of which is pharmacologically active and may contribute 10% to 20% of the effect of bosentan. Bosentan is an inducer of CYP2C9 and CYP3A and possibly also of CYP2C19." |
| Excretion | "Bosentan is eliminated by biliary excretion following metabolism in the liver. Less than 3% of an administered oral dose is recovered in urine." |

Source: [DailyMed: bosentan prescribing information, Zydus Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c1e75179-cbea-4535-8709-f6d79c1d4004), label version 2025-11-12; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-bosentan-1 -->

<!-- review:begin nz-lsmpc-20261225-bosentan-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Bosentan Dr Reddy's, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Bosentan may cause birth defects and is contraindicated in pregnancy, see
> Contraindications and Warnings and Precautions.

Source: [Bosentan Dr Reddy's — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/bosentandrreddystab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2550067; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-bosentan-1 -->

## Safety Considerations

- **Drug Interactions:** 100 interactions were recorded. The 20 listed in the data are all of moderate severity. They include corticosteroids (hydrocortisone, triamcinolone, dexamethasone, betamethasone), antidiabetic agents (pioglitazone, acetohexamide, chlorpropamide, canagliflozin, dapagliflozin, empagliflozin, ertugliflozin), and CYP-interacting drugs (clarithromycin, cimetidine, metronidazole, aprepitant, clotrimazole). This is relevant in rheumatoid arthritis, where corticosteroids are often co-prescribed.

Please refer to the package insert for warnings and contraindications, as these were not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high, but the support is limited to two animal studies. There are no clinical trials and no human studies in rheumatoid arthritis, so the evidence level is L5.

**To proceed, the following is needed:**
- Human clinical data (for example, a pilot trial) of bosentan in rheumatoid arthritis
- Mechanism-of-action data and package insert warnings and contraindications
- A review of the interaction burden with corticosteroids and other drugs commonly used in rheumatoid arthritis, and of the liver and haematological safety profile

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Two single-ingredient bosentan licences (Bosentan Dr Reddy's, 62.5 mg and 125 mg tablets) are recorded in the local data, and the market sta" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism-of-action data for bosentan are not available in the data compiled for this report, so this reasoning relies on the published preclinical literature" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: Tracleer (bosentan) prescribing information, Actelion Pharmaceuticals US, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=749e42fb-2fe0-45dd-9268-b43bb3f4081c) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: bosentan prescribing information, Zydus Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=c1e75179-cbea-4535-8709-f6d79c1d4004) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Bosentan Dr Reddy's added as a quotation | Added a sourced section | [Bosentan Dr Reddy's — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/b/bosentandrreddystab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

